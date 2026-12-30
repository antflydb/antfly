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

pub const Stats = struct {
    cpu_available: bool = false,
    user_cpu_ns: u64 = 0,
    system_cpu_ns: u64 = 0,
    available: bool = false,
    resident_bytes: u64 = 0,
    peak_resident_bytes: u64 = 0,
    anonymous_bytes: u64 = 0,
    private_dirty_bytes: u64 = 0,
    footprint_bytes: u64 = 0,
    peak_footprint_bytes: u64 = 0,
    wired_bytes: u64 = 0,
    pageins: u64 = 0,
    malloc_available: bool = false,
    malloc_allocated_bytes: u64 = 0,
    malloc_zone_bytes: u64 = 0,
};

pub const EnvelopeSource = enum {
    cgroup_v2,
    cgroup_v1,
    host,
    unavailable,
};

pub const Envelope = struct {
    limit_bytes: u64 = 0,
    source: EnvelopeSource = .unavailable,
};

const CgroupVersion = enum { v1, v2 };

const CgroupPaths = struct {
    v2: ?[]const u8 = null,
    v1_memory: ?[]const u8 = null,
    v1_cpu: ?[]const u8 = null,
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
        return self.root_len != 0 and self.mount_point_len != 0;
    }
};

const CgroupMounts = struct {
    v2: CgroupMount = .{},
    v1_memory: CgroupMount = .{},
    v1_cpu: CgroupMount = .{},
};

pub const CpuCapacity = struct {
    /// Preserve fractional CFS capacity independently of integer fan-out.
    millicpus: u64 = 1000,
    source: EnvelopeSource = .unavailable,

    pub fn parallelism(self: CpuCapacity) usize {
        return @intCast(@max(1, @min(self.millicpus / 1000, std.math.maxInt(usize))));
    }
};

/// Affinity constrains CPU placement; cgroup quota constrains CPU time. Both
/// apply, including ancestor limits visible inside the controller mount.
pub fn cpuCapacity() CpuCapacity {
    if (comptime builtin.os.tag == .freestanding) return .{ .millicpus = 1000 };
    const affinity = std.Thread.getCpuCount() catch 1;
    var capacity: CpuCapacity = .{ .millicpus = @as(u64, @intCast(affinity)) *| 1000, .source = .host };
    if (builtin.os.tag != .linux) return capacity;
    var buffer: [4096]u8 = undefined;
    const bytes = readSmallLinuxFile("/proc/self/cgroup", &buffer) orelse return capacity;
    const paths = parseCgroupPaths(bytes);
    var quota = probeCgroupMounts(CpuCapacity, probeCpuMountInfoLine, paths);
    // Retain a canonical fallback for environments without readable mountinfo.
    if (quota == null) {
        if (paths.v2) |path| quota = readCpuHierarchy("/sys/fs/cgroup", "/", path, .v2);
        if (paths.v1_cpu) |path| {
            if (readCpuHierarchy("/sys/fs/cgroup/cpu", "/", path, .v1)) |v1|
                if (quota == null or v1.millicpus < quota.?.millicpus) {
                    quota = v1;
                };
        }
    }
    if (quota) |limit| if (limit.millicpus < capacity.millicpus) {
        capacity = limit;
    };
    return capacity;
}

fn quotaMillicpus(quota: []const u8, period: []const u8) ?u64 {
    const numerator = std.fmt.parseUnsigned(u64, quota, 10) catch return null;
    const denominator = std.fmt.parseUnsigned(u64, period, 10) catch return null;
    if (numerator == 0 or denominator == 0) return null;
    const value = @as(u128, numerator) * 1000 / denominator;
    return @intCast(@max(1, @min(value, std.math.maxInt(u64))));
}

fn parseCpuMax(bytes: []const u8) ?u64 {
    var fields = std.mem.tokenizeAny(u8, bytes, " \t\r\n");
    const quota = fields.next() orelse return null;
    const period = fields.next() orelse return null;
    if (fields.next() != null) return null;
    return quotaMillicpus(quota, period);
}

fn readCpuHierarchy(mount_point: []const u8, mount_root: []const u8, process_path: []const u8, version: CgroupVersion) ?CpuCapacity {
    return readCpuHierarchyWithReader(mount_point, mount_root, process_path, version, readSmallLinuxFile);
}

fn readCpuHierarchyWithReader(mount_point: []const u8, mount_root: []const u8, process_path: []const u8, version: CgroupVersion, comptime readFile: fn ([]const u8, []u8) ?[]const u8) ?CpuCapacity {
    const relative = cgroupPathRelativeToMount(process_path, mount_root) orelse return null;
    var directory_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var directory = cgroupDirectoryPath(&directory_buffer, mount_point, relative) orelse return null;
    const root_len = @max(@as(usize, 1), std.mem.trimEnd(u8, mount_point, "/").len);
    var best: ?CpuCapacity = null;
    var at_leaf = true;
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var quota_buffer: [128]u8 = undefined;
    var period_buffer: [128]u8 = undefined;
    while (directory.len >= root_len) {
        const filename = if (version == .v2) "cpu.max" else "cpu.cfs_quota_us";
        const path = std.fmt.bufPrint(&path_buffer, "{s}/{s}", .{ directory, filename }) catch break;
        const raw = readFile(path, &quota_buffer);
        // Namespace-relative paths may match several controller mounts.
        // Only ancestors of a leaf present on this mount constrain us.
        if (at_leaf and raw == null) {
            if (version != .v2) return null;
            // A v2 child without an enabled CPU controller still inherits
            // its parent's quota. Confirm the leaf via the core interface.
            const type_path = std.fmt.bufPrint(&path_buffer, "{s}/cgroup.type", .{directory}) catch return null;
            if (readFile(type_path, &period_buffer) == null) return null;
        }
        at_leaf = false;
        const limit = if (version == .v2)
            if (raw) |value| parseCpuMax(value) else null
        else v1: {
            const period_path = std.fmt.bufPrint(&path_buffer, "{s}/cpu.cfs_period_us", .{directory}) catch break;
            const period = readFile(period_path, &period_buffer) orelse break :v1 null;
            break :v1 if (raw) |value| quotaMillicpus(std.mem.trim(u8, value, " \t\r\n"), std.mem.trim(u8, period, " \t\r\n")) else null;
        };
        if (limit) |value| if (best == null or value < best.?.millicpus) {
            best = .{ .millicpus = value, .source = if (version == .v2) .cgroup_v2 else .cgroup_v1 };
        };
        if (directory.len == root_len) break;
        const parent = std.fs.path.dirname(directory) orelse break;
        directory = directory_buffer[0..parent.len];
    }
    return best;
}

fn probeCpuMountInfoLine(line: []const u8, paths: CgroupPaths, best: *?CpuCapacity) void {
    var mounts = CgroupMounts{};
    parseCgroupMountInfoLine(line, &mounts);
    inline for (.{ .{ paths.v2, &mounts.v2, CgroupVersion.v2 }, .{ paths.v1_cpu, &mounts.v1_cpu, CgroupVersion.v1 } }) |controller| {
        if (controller[0]) |path| if (controller[1].valid()) {
            if (readCpuHierarchy(controller[1].mountPoint(), controller[1].root(), path, controller[2])) |limit|
                if (best.* == null or limit.millicpus < best.*.?.millicpus) {
                    best.* = limit;
                };
        };
    }
}

/// Resolve the finite physical envelope visible to this process. Linux walks
/// the process's actual cgroup leaf and every ancestor, including noncanonical
/// and subtree mounts; a host fallback is used only when no finite controller
/// limit is visible.
pub fn systemEnvelope() Envelope {
    if (builtin.os.tag == .linux) {
        if (linuxCgroupEnvelope()) |envelope| return envelope;
    }
    const total = std.process.totalSystemMemory() catch return .{};
    if (total == 0) return .{};
    return .{ .limit_bytes = total, .source = .host };
}

fn linuxCgroupEnvelope() ?Envelope {
    var cgroup_buffer: [4096]u8 = undefined;
    const cgroup_bytes = readSmallLinuxFile("/proc/self/cgroup", &cgroup_buffer) orelse
        return null;
    const paths = parseCgroupPaths(cgroup_bytes);

    if (paths.v2) |path| {
        const probe = readCgroupHierarchyLimit(
            "/sys/fs/cgroup",
            "/",
            path,
            "memory.max",
            .v2,
        );
        if (probe.leaf_present) {
            if (probe.limit_bytes) |limit|
                return .{ .limit_bytes = limit, .source = .cgroup_v2 };
            return null;
        }
    }
    if (paths.v1_memory) |path| {
        const probe = readCgroupHierarchyLimit(
            "/sys/fs/cgroup/memory",
            "/",
            path,
            "memory.limit_in_bytes",
            .v1,
        );
        if (probe.leaf_present) {
            if (probe.limit_bytes) |limit|
                return .{ .limit_bytes = limit, .source = .cgroup_v1 };
            return null;
        }
    }
    return probeCgroupMountLimits(paths);
}

fn controllerListContains(controllers: []const u8, expected: []const u8) bool {
    var it = std.mem.splitScalar(u8, controllers, ',');
    while (it.next()) |controller| {
        if (std.mem.eql(u8, controller, expected)) return true;
    }
    return false;
}

fn isSafeAbsoluteCgroupPath(path: []const u8) bool {
    if (path.len == 0 or path[0] != '/' or std.mem.indexOfScalar(u8, path, 0) != null)
        return false;
    var components = std.mem.splitScalar(u8, path, '/');
    while (components.next()) |component| {
        if (std.mem.eql(u8, component, ".") or std.mem.eql(u8, component, ".."))
            return false;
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
        } else {
            if (controllerListContains(controllers, "memory")) result.v1_memory = path;
            if (controllerListContains(controllers, "cpu")) result.v1_cpu = path;
        }
    }
    return result;
}

const LinuxLimit = struct {
    present: bool = false,
    finite_bytes: ?u64 = null,
};

fn readLinuxLimit(path: []const u8, version: CgroupVersion) LinuxLimit {
    var buffer: [128]u8 = undefined;
    const bytes = readSmallLinuxFile(path, &buffer) orelse return .{};
    const raw = std.mem.trim(u8, bytes, " \t\r\n");
    if (raw.len == 0 or std.mem.eql(u8, raw, "max")) return .{ .present = true };
    const value = std.fmt.parseUnsigned(u64, raw, 10) catch return .{ .present = true };
    if (value == 0) return .{ .present = true };
    if (version == .v1 and value >= std.math.maxInt(u64) / 2)
        return .{ .present = true };
    return .{ .present = true, .finite_bytes = value };
}

fn decodeMountInfoPath(destination: []u8, encoded: []const u8) ?usize {
    if (encoded.len == 0 or encoded[0] != '/') return null;
    var source_index: usize = 0;
    var destination_index: usize = 0;
    while (source_index < encoded.len) {
        if (destination_index == destination.len) return null;
        if (encoded[source_index] == '\\' and source_index + 3 < encoded.len) {
            const digits = encoded[source_index + 1 .. source_index + 4];
            if (digits[0] >= '0' and digits[0] <= '7' and
                digits[1] >= '0' and digits[1] <= '7' and
                digits[2] >= '0' and digits[2] <= '7')
            {
                destination[destination_index] = @intCast(
                    @as(u16, digits[0] - '0') * 64 +
                        @as(u16, digits[1] - '0') * 8 +
                        @as(u16, digits[2] - '0'),
                );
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
    const is_v1_cpu = std.mem.eql(u8, filesystem_type, "cgroup") and
        controllerListContains(super_options, "cpu");
    if (!is_v2 and !is_v1_memory and !is_v1_cpu) return;

    const mount = if (is_v2) &mounts.v2 else if (is_v1_memory) &mounts.v1_memory else &mounts.v1_cpu;
    mount.root_len = decodeMountInfoPath(&mount.root_storage, encoded_root) orelse return;
    mount.mount_point_len = decodeMountInfoPath(
        &mount.mount_point_storage,
        encoded_mount_point,
    ) orelse return;
    if (is_v1_cpu and is_v1_memory) mounts.v1_cpu = mount.*;
}

fn cgroupPathRelativeToMount(process_path: []const u8, mount_root: []const u8) ?[]const u8 {
    if (!isSafeAbsoluteCgroupPath(process_path) or !isSafeAbsoluteCgroupPath(mount_root))
        return null;
    if (std.mem.eql(u8, process_path, "/")) return process_path;
    if (std.mem.eql(u8, mount_root, "/")) return process_path;
    if (std.mem.eql(u8, process_path, mount_root)) return "/";
    if (std.mem.startsWith(u8, process_path, mount_root) and
        process_path.len > mount_root.len and process_path[mount_root.len] == '/')
        return process_path[mount_root.len..];
    return process_path;
}

fn cgroupDirectoryPath(buffer: []u8, mount_point: []const u8, relative: []const u8) ?[]u8 {
    if (!isSafeAbsoluteCgroupPath(mount_point) or !isSafeAbsoluteCgroupPath(relative))
        return null;
    const trimmed_mount = std.mem.trimEnd(u8, mount_point, "/");
    if (trimmed_mount.len == 0) return std.fmt.bufPrint(buffer, "{s}", .{relative}) catch null;
    return if (std.mem.eql(u8, relative, "/"))
        std.fmt.bufPrint(buffer, "{s}", .{trimmed_mount}) catch null
    else
        std.fmt.bufPrint(buffer, "{s}{s}", .{ trimmed_mount, relative }) catch null;
}

const CgroupLimitProbe = struct {
    limit_bytes: ?u64 = null,
    leaf_present: bool = false,
};

fn readCgroupHierarchyLimit(
    mount_point: []const u8,
    mount_root: []const u8,
    process_path: []const u8,
    limit_filename: []const u8,
    version: CgroupVersion,
) CgroupLimitProbe {
    const relative = cgroupPathRelativeToMount(process_path, mount_root) orelse return .{};
    var directory_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var directory = cgroupDirectoryPath(&directory_buffer, mount_point, relative) orelse return .{};
    const leaf_len = directory.len;
    const hierarchy_root_len = @max(@as(usize, 1), std.mem.trimEnd(u8, mount_point, "/").len);
    var result = CgroupLimitProbe{};
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    while (directory.len >= hierarchy_root_len) {
        const path = std.fmt.bufPrint(&path_buffer, "{s}/{s}", .{ directory, limit_filename }) catch break;
        const limit = readLinuxLimit(path, version);
        if (directory.len == leaf_len) result.leaf_present = limit.present;
        if (limit.finite_bytes) |value| {
            result.limit_bytes = if (result.limit_bytes) |existing| @min(existing, value) else value;
        }
        if (directory.len == hierarchy_root_len) break;
        const parent = std.fs.path.dirname(directory) orelse break;
        if (parent.len < hierarchy_root_len) break;
        directory = directory_buffer[0..parent.len];
    }
    return result;
}

fn probeCgroupMountInfoLine(line: []const u8, paths: CgroupPaths, best: *?Envelope) void {
    var mounts = CgroupMounts{};
    parseCgroupMountInfoLine(line, &mounts);
    if (paths.v2) |path| {
        if (mounts.v2.valid()) {
            const probe = readCgroupHierarchyLimit(
                mounts.v2.mountPoint(),
                mounts.v2.root(),
                path,
                "memory.max",
                .v2,
            );
            if (probe.leaf_present) if (probe.limit_bytes) |limit| {
                if (best.* == null or limit < best.*.?.limit_bytes)
                    best.* = .{ .limit_bytes = limit, .source = .cgroup_v2 };
            };
        }
    }
    if (paths.v1_memory) |path| {
        if (mounts.v1_memory.valid()) {
            const probe = readCgroupHierarchyLimit(
                mounts.v1_memory.mountPoint(),
                mounts.v1_memory.root(),
                path,
                "memory.limit_in_bytes",
                .v1,
            );
            if (probe.leaf_present) if (probe.limit_bytes) |limit| {
                if (best.* == null or limit < best.*.?.limit_bytes)
                    best.* = .{ .limit_bytes = limit, .source = .cgroup_v1 };
            };
        }
    }
}

fn probeCgroupMountLimits(paths: CgroupPaths) ?Envelope {
    return probeCgroupMounts(Envelope, probeCgroupMountInfoLine, paths);
}

fn probeCgroupMounts(comptime T: type, comptime visit: fn ([]const u8, CgroupPaths, *?T) void, paths: CgroupPaths) ?T {
    if (builtin.os.tag != .linux) return null;
    const fd = std.posix.openat(
        std.posix.AT.FDCWD,
        "/proc/self/mountinfo",
        .{ .ACCMODE = .RDONLY, .CLOEXEC = true },
        0,
    ) catch return null;
    defer _ = std.posix.system.close(fd);

    var best: ?T = null;
    var read_buffer: [4096]u8 = undefined;
    var line_buffer: [8192]u8 = undefined;
    var line_len: usize = 0;
    var discard_line = false;
    while (true) {
        const count = std.posix.read(fd, &read_buffer) catch return best;
        if (count == 0) break;
        for (read_buffer[0..count]) |byte| {
            if (byte == '\n') {
                if (!discard_line and line_len != 0)
                    visit(line_buffer[0..line_len], paths, &best);
                line_len = 0;
                discard_line = false;
            } else if (!discard_line) {
                if (line_len == line_buffer.len) {
                    line_len = 0;
                    discard_line = true;
                } else {
                    line_buffer[line_len] = byte;
                    line_len += 1;
                }
            }
        }
    }
    if (!discard_line and line_len != 0)
        visit(line_buffer[0..line_len], paths, &best);
    return best;
}

/// Memory that contributes to process pressure rather than clean file-backed
/// mappings. RSS is still reported separately for diagnostics, but durable
/// stores can map large files whose resident clean pages are reclaimable.
pub fn pressureWorkingSetBytes(stats: Stats) u64 {
    if (builtin.os.tag == .macos and stats.footprint_bytes != 0) return stats.footprint_bytes;
    if (builtin.os.tag == .linux) {
        const private_bytes = @max(stats.anonymous_bytes, stats.private_dirty_bytes);
        if (private_bytes != 0) return private_bytes;
    }
    if (stats.footprint_bytes != 0) return stats.footprint_bytes;
    return stats.resident_bytes;
}

pub fn snapshot() Stats {
    var stats = pressureSnapshot();
    const cpu = processCpuSnapshot();
    stats.cpu_available = cpu.available;
    stats.user_cpu_ns = cpu.user_ns;
    stats.system_cpu_ns = cpu.system_ns;
    if (!stats.available) return stats;
    if (comptime is_glibc) {
        if (Glibc.resolve()) |mallinfo2| Glibc.record(&stats, mallinfo2());
    }
    if (builtin.os.tag != .macos) return stats;

    const malloc_stats = darwin.mallocStats();
    stats.malloc_available = malloc_stats.available;
    stats.malloc_allocated_bytes = malloc_stats.allocated_bytes;
    stats.malloc_zone_bytes = malloc_stats.zone_bytes;
    return stats;
}

const is_glibc = builtin.os.tag == .linux and builtin.link_libc and builtin.abi.isGnu();

const Glibc = struct {
    const Info = extern struct {
        arena: usize,
        ordblks: usize,
        smblks: usize,
        hblks: usize,
        hblkhd: usize,
        usmblks: usize,
        fsmblks: usize,
        uordblks: usize,
        fordblks: usize,
        keepcost: usize,
    };

    const Mallinfo2 = *const fn () callconv(.c) Info;
    var cached = std.atomic.Value(?Mallinfo2).init(null);
    var resolved = std.atomic.Value(bool).init(false);

    // Release binaries target glibc 2.28. Resolve the 2.33 addition in the
    // default symbol scope at runtime, caching misses too. Concurrent first
    // samples may perform the same lookup without blocking on a new lock.
    fn resolve() ?Mallinfo2 {
        if (!resolved.load(.acquire)) {
            const symbol = std.c.dlsym(null, "mallinfo2");
            cached.store(@ptrCast(@alignCast(symbol)), .monotonic);
            resolved.store(true, .release);
        }
        return cached.load(.monotonic);
    }

    fn record(stats: *Stats, info: Info) void {
        // The arena total includes free chunks. Direct mmaps are separate.
        // Neither number measures physical residency.
        stats.malloc_available = true;
        stats.malloc_allocated_bytes = @as(u64, info.uordblks) +| info.hblkhd;
        stats.malloc_zone_bytes = @as(u64, info.arena) +| info.hblkhd;
    }
};

test "glibc totals include direct mappings once and exclude free chunks from usage" {
    var info = std.mem.zeroes(Glibc.Info);
    info.arena = 100;
    info.uordblks = 60;
    info.fordblks = 40;
    info.hblkhd = 20;
    var stats = Stats{};
    Glibc.record(&stats, info);
    try std.testing.expect(stats.malloc_available);
    try std.testing.expectEqual(80, stats.malloc_allocated_bytes);
    try std.testing.expectEqual(120, stats.malloc_zone_bytes);
}

test "Linux allocator sampling is optional and confined to full snapshots" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try std.testing.expect(!pressureSnapshot().malloc_available);
    const stats = snapshot();
    if (!stats.available) return error.SkipZigTest;
    const supported = is_glibc and std.c.dlsym(null, "mallinfo2") != null;
    try std.testing.expectEqual(supported, stats.malloc_available);
    try std.testing.expect(stats.malloc_zone_bytes >= stats.malloc_allocated_bytes);
}

const CpuStats = struct {
    available: bool = false,
    user_ns: u64 = 0,
    system_ns: u64 = 0,
};

fn processCpuSnapshot() CpuStats {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return .{};
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    return .{
        .available = true,
        .user_ns = timevalNs(usage.utime),
        .system_ns = timevalNs(usage.stime),
    };
}

fn timevalNs(value: anytype) u64 {
    if (value.sec < 0 or value.usec < 0) return 0;
    const seconds: u64 = @intCast(value.sec);
    const microseconds: u64 = @intCast(value.usec);
    const seconds_ns = std.math.mul(u64, seconds, std.time.ns_per_s) catch std.math.maxInt(u64);
    const microseconds_ns = std.math.mul(u64, microseconds, std.time.ns_per_us) catch std.math.maxInt(u64);
    return seconds_ns +| microseconds_ns;
}

/// OS-attributed storage traffic, including all threads in this process.
/// These counters exclude page-cache hits and can lag asynchronous writes.
pub const DiskBytes = struct { read: u64, written: u64 };

pub fn processDiskBytes() ?DiskBytes {
    if (builtin.os.tag == .linux) {
        var buf: [4096]u8 = undefined;
        const data = readSmallLinuxFile("/proc/self/io", &buf) orelse return null;
        return .{
            .read = parseProcStatusBytes(data, "read_bytes:") orelse return null,
            .written = parseProcStatusBytes(data, "write_bytes:") orelse return null,
        };
    }
    if (builtin.os.tag != .macos) return null;
    var info: darwin.rusage_info_current = std.mem.zeroes(darwin.rusage_info_current);
    if (darwin.proc_pid_rusage(darwin.getpid(), darwin.RUSAGE_INFO_CURRENT, @ptrCast(&info)) != 0) return null;
    return .{ .read = info.ri_diskio_bytesread, .written = info.ri_diskio_byteswritten };
}

/// Low-overhead OS memory-pressure sample for hot qualification loops. This
/// intentionally excludes allocator-zone enumeration, which is expensive and
/// can double-count allocations when zones overlap.
pub fn pressureSnapshot() Stats {
    if (builtin.os.tag == .linux) return linuxSnapshot();
    if (builtin.os.tag != .macos) return .{};

    var info: darwin.rusage_info_current = std.mem.zeroes(darwin.rusage_info_current);
    const rc = darwin.proc_pid_rusage(darwin.getpid(), darwin.RUSAGE_INFO_CURRENT, @ptrCast(&info));
    if (rc != 0) return .{};

    return .{
        .available = true,
        .resident_bytes = info.ri_resident_size,
        .peak_resident_bytes = processPeakResidentBytes(),
        .footprint_bytes = info.ri_phys_footprint,
        .peak_footprint_bytes = info.ri_lifetime_max_phys_footprint,
        .wired_bytes = info.ri_wired_size,
        .pageins = info.ri_pageins,
    };
}

fn linuxSnapshot() Stats {
    var out = linuxStatusSnapshot() orelse return .{};
    out.private_dirty_bytes = linuxStatusValueBytes("/proc/self/smaps_rollup", "Private_Dirty:") orelse 0;
    return out;
}

fn linuxStatusSnapshot() ?Stats {
    var buf: [16 * 1024]u8 = undefined;
    const contents = readProcFile("/proc/self/status", &buf) orelse return null;
    const resident_bytes = parseProcStatusBytes(contents, "VmRSS:") orelse return null;
    const anonymous_bytes = parseProcStatusBytes(contents, "RssAnon:") orelse 0;
    return .{
        .available = true,
        .resident_bytes = resident_bytes,
        .peak_resident_bytes = processPeakResidentBytes(),
        .anonymous_bytes = anonymous_bytes,
        .footprint_bytes = resident_bytes,
        .peak_footprint_bytes = processPeakResidentBytes(),
    };
}

fn processPeakResidentBytes() u64 {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return 0;
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    if (usage.maxrss <= 0) return 0;
    const maxrss: u64 = @intCast(usage.maxrss);
    return switch (builtin.os.tag) {
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => maxrss,
        .linux => std.math.mul(u64, maxrss, 1024) catch std.math.maxInt(u64),
        else => maxrss,
    };
}

fn linuxStatusValueBytes(path: []const u8, key: []const u8) ?u64 {
    var buf: [64 * 1024]u8 = undefined;
    const contents = readProcFile(path, &buf) orelse return null;
    return parseProcStatusBytes(contents, key);
}

pub const FileCachePressure = struct {
    current: u64,
    limit: u64,
    major: u64,
    refault: u64,
    stalled_us: u64,
    // A newly created cgroup can legitimately report total=0.
    io_us: ?u64 = null,
};

fn pressureNumber(text: []const u8, key: []const u8) ?u64 {
    var lines = std.mem.tokenizeScalar(u8, text, '\n');
    while (lines.next()) |line| {
        var words = std.mem.tokenizeAny(u8, line, " \t");
        const name = words.next() orelse continue;
        if (!std.mem.eql(u8, name, key)) continue;
        if (std.mem.eql(u8, key, "some")) {
            while (words.next()) |field| if (std.mem.startsWith(u8, field, "total="))
                return std.fmt.parseUnsigned(u64, field[6..], 10) catch null;
            return null;
        }
        return std.fmt.parseUnsigned(u64, words.next() orelse return null, 10) catch null;
    }
    return null;
}

/// Resolve the process's own cgroup only. A parent's counters include
/// unrelated workloads, even when its limit also applies to this process.
fn PressureLeaf(comptime readFile: fn ([]const u8, []u8) ?[]const u8) type {
    return struct {
        const Self = @This();
        directory: [4096]u8 = undefined,
        len: usize = 0,
        limit: u64 = 0,

        fn read(self: *const Self, name: []const u8, data: []u8) ?[]const u8 {
            var buf: [4096]u8 = undefined;
            const path = std.fmt.bufPrint(&buf, "{s}/{s}", .{ self.directory[0..self.len], name }) catch return null;
            return readFile(path, data);
        }

        fn open(mount_point: []const u8, root: []const u8, path: []const u8) ?Self {
            const relative = cgroupPathRelativeToMount(path, root) orelse return null;
            var leaf = Self{};
            leaf.len = (cgroupDirectoryPath(&leaf.directory, mount_point, relative) orelse return null).len;
            var buf: [128]u8 = undefined;
            const field = std.mem.trim(u8, leaf.read("memory.max", &buf) orelse return null, " \n\r\t");
            if (!std.mem.eql(u8, field, "max"))
                leaf.limit = std.fmt.parseUnsigned(u64, field, 10) catch return null;
            return leaf;
        }

        fn visit(line: []const u8, paths: CgroupPaths, found: *?Self) void {
            if (found.* != null) return;
            var mounts = CgroupMounts{};
            parseCgroupMountInfoLine(line, &mounts);
            if (mounts.v2.valid())
                found.* = open(mounts.v2.mountPoint(), mounts.v2.root(), paths.v2 orelse return);
        }

        fn sample(self: *const Self, include_io: bool) ?FileCachePressure {
            var buf: [8192]u8 = undefined;
            const current = self.read("memory.current", &buf) orelse return null;
            const usage = std.fmt.parseUnsigned(u64, std.mem.trim(u8, current, " \n\r\t"), 10) catch return null;
            const stats = self.read("memory.stat", &buf) orelse return null;
            const major = pressureNumber(stats, "pgmajfault") orelse return null;
            const refault = pressureNumber(stats, "workingset_refault_file") orelse return null;
            const stalled = pressureNumber(self.read("memory.pressure", &buf) orelse return null, "some") orelse return null;
            const io_us = if (include_io) pressureNumber(self.read("io.pressure", &buf) orelse "", "some") else null;
            return .{ .current = usage, .limit = self.limit, .major = major, .refault = refault, .stalled_us = stalled, .io_us = io_us };
        }
    };
}

/// A container may inherit a VM limit and report "max". In that case
/// the manager supplies its own anonymous memory threshold.
pub fn fileCachePressure(include_io: bool) ?FileCachePressure {
    if (builtin.os.tag != .linux) return null;
    var member: [4096]u8 = undefined;
    const paths = parseCgroupPaths(readSmallLinuxFile("/proc/self/cgroup", &member) orelse return null);
    const path = paths.v2 orelse return null;
    const Leaf = PressureLeaf(readSmallLinuxFile);
    // Keep the ordinary path cheap, including when the kernel lacks PSI.
    const leaf = Leaf.open("/sys/fs/cgroup", "/", path) orelse probeCgroupMounts(Leaf, Leaf.visit, paths) orelse return null;
    return leaf.sample(include_io);
}

test "lifetime pressure follows a delegated mount to the process leaf and distinguishes idle IO" {
    const Leaf = PressureLeaf(struct {
        fn read(path: []const u8, buf: []u8) ?[]const u8 {
            const prefix = "/run/antfly cg/worker/";
            if (!std.mem.startsWith(u8, path, prefix)) return null;
            const name = path[prefix.len..];
            inline for (.{
                .{ "memory.max", "max\n" },
                .{ "memory.current", "211\n" },
                .{ "memory.stat", "pgmajfault 12\nworkingset_refault_file 400\n" },
                .{ "memory.pressure", "some total=31\n" },
                .{ "io.pressure", "some total=0\n" },
            }) |entry| {
                if (std.mem.eql(u8, name, entry[0])) {
                    @memcpy(buf[0..entry[1].len], entry[1]);
                    return buf[0..entry[1].len];
                }
            }
            return null;
        }
    }.read);
    const paths = parseCgroupPaths("0::/kubepods.slice/worker\n");
    var leaf = Leaf.open("/sys/fs/cgroup", "/", paths.v2.?);
    try std.testing.expect(leaf == null);
    Leaf.visit("36 29 0:32 /kubepods.slice /run/antfly\\040cg rw - cgroup2 cgroup rw", paths, &leaf);
    try std.testing.expectEqual(FileCachePressure{
        .current = 211,
        .limit = 0,
        .major = 12,
        .refault = 400,
        .stalled_us = 31,
        .io_us = 0,
    }, leaf.?.sample(true).?);
    try std.testing.expect(leaf.?.sample(false).?.io_us == null);
}

test "lifetime pressure parses file refaults and cumulative stalls only" {
    try std.testing.expectEqual(6, pressureNumber("workingset_refault_anon 8\nworkingset_refault_file 6\n", "workingset_refault_file").?);
    try std.testing.expectEqual(81, pressureNumber("some avg10=0.00 total=81\nfull total=4", "some").?);
    try std.testing.expect(pressureNumber("pgmajfault -1", "pgmajfault") == null);
    try std.testing.expect(pressureNumber("some avg10=4", "some") == null);
}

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

fn readProcFile(path: []const u8, buf: []u8) ?[]const u8 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var file = std.Io.Dir.openFileAbsolute(io_impl.io(), path, .{}) catch return null;
    defer file.close(io_impl.io());
    var reader = file.reader(io_impl.io(), &.{});
    const n = reader.interface.readSliceShort(buf) catch return null;
    return buf[0..n];
}

fn parseProcStatusBytes(contents: []const u8, key: []const u8) ?u64 {
    var lines = std.mem.splitScalar(u8, contents, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, key)) continue;
        var fields = std.mem.tokenizeAny(u8, line[key.len..], " \t");
        const raw_value = fields.next() orelse return null;
        const value = std.fmt.parseInt(u64, raw_value, 10) catch return null;
        const unit = fields.next() orelse return value;
        if (std.mem.eql(u8, unit, "kB")) return value * 1024;
        return value;
    }
    return null;
}

const darwin = if (builtin.os.tag == .macos) struct {
    const darwin_c_int = i32;
    const mach_port_t = u32;
    const kern_return_t = i32;
    const vm_address_t = usize;
    const vm_size_t = usize;
    const memory_reader_t = ?*const fn (mach_port_t, vm_address_t, vm_size_t, *?*anyopaque) callconv(.c) kern_return_t;

    pub const RUSAGE_INFO_CURRENT: darwin_c_int = 6;

    pub const rusage_info_current = extern struct {
        ri_uuid: [16]u8,
        ri_user_time: u64,
        ri_system_time: u64,
        ri_pkg_idle_wkups: u64,
        ri_interrupt_wkups: u64,
        ri_pageins: u64,
        ri_wired_size: u64,
        ri_resident_size: u64,
        ri_phys_footprint: u64,
        ri_proc_start_abstime: u64,
        ri_proc_exit_abstime: u64,
        ri_child_user_time: u64,
        ri_child_system_time: u64,
        ri_child_pkg_idle_wkups: u64,
        ri_child_interrupt_wkups: u64,
        ri_child_pageins: u64,
        ri_child_elapsed_abstime: u64,
        ri_diskio_bytesread: u64,
        ri_diskio_byteswritten: u64,
        ri_cpu_time_qos_default: u64,
        ri_cpu_time_qos_maintenance: u64,
        ri_cpu_time_qos_background: u64,
        ri_cpu_time_qos_utility: u64,
        ri_cpu_time_qos_legacy: u64,
        ri_cpu_time_qos_user_initiated: u64,
        ri_cpu_time_qos_user_interactive: u64,
        ri_billed_system_time: u64,
        ri_serviced_system_time: u64,
        ri_logical_writes: u64,
        ri_lifetime_max_phys_footprint: u64,
        ri_instructions: u64,
        ri_cycles: u64,
        ri_billed_energy: u64,
        ri_serviced_energy: u64,
        ri_interval_max_phys_footprint: u64,
        ri_runnable_time: u64,
        ri_flags: u64,
        ri_user_ptime: u64,
        ri_system_ptime: u64,
        ri_pinstructions: u64,
        ri_pcycles: u64,
        ri_energy_nj: u64,
        ri_penergy_nj: u64,
        ri_secure_time_in_system: u64,
        ri_secure_ptime_in_system: u64,
        ri_reserved: [12]u64,
    };

    const malloc_statistics_t = extern struct {
        blocks_in_use: c_uint,
        size_in_use: usize,
        max_size_in_use: usize,
        size_allocated: usize,
    };

    const MallocStats = struct {
        available: bool = false,
        allocated_bytes: u64 = 0,
        zone_bytes: u64 = 0,
    };

    fn mallocStats() MallocStats {
        var zones: [*]vm_address_t = undefined;
        var zone_count: c_uint = 0;
        if (malloc_get_all_zones(mach_task_self_, null, &zones, &zone_count) != 0) {
            return mallocStatsForDefaultZone();
        }

        var out: MallocStats = .{ .available = true };
        for (zones[0..zone_count]) |zone_addr| {
            var zone_stats: malloc_statistics_t = std.mem.zeroes(malloc_statistics_t);
            const zone: *anyopaque = @ptrFromInt(zone_addr);
            malloc_zone_statistics(zone, &zone_stats);
            out.allocated_bytes +|= @intCast(zone_stats.size_in_use);
            out.zone_bytes +|= @intCast(zone_stats.size_allocated);
        }
        return out;
    }

    fn mallocStatsForDefaultZone() MallocStats {
        const zone = malloc_default_zone() orelse return .{};
        var zone_stats: malloc_statistics_t = std.mem.zeroes(malloc_statistics_t);
        malloc_zone_statistics(zone, &zone_stats);
        return .{
            .available = true,
            .allocated_bytes = @intCast(zone_stats.size_in_use),
            .zone_bytes = @intCast(zone_stats.size_allocated),
        };
    }

    extern "c" fn proc_pid_rusage(pid: darwin_c_int, flavor: darwin_c_int, buffer: *rusage_info_current) darwin_c_int;
    extern "c" fn getpid() darwin_c_int;
    extern "c" var mach_task_self_: mach_port_t;
    extern "c" fn malloc_get_all_zones(task: mach_port_t, reader: memory_reader_t, addresses: *[*]vm_address_t, count: *c_uint) kern_return_t;
    extern "c" fn malloc_default_zone() ?*anyopaque;
    extern "c" fn malloc_zone_statistics(zone: *anyopaque, stats: *malloc_statistics_t) void;
} else struct {};

test "cgroup paths reject traversal while preserving dotted names" {
    const paths = parseCgroupPaths(
        \\0::/system.slice/antfly.service
        \\7:cpu,cpuacct:/system.slice/antfly.service
        \\6:memory:/production/antfly
        \\
    );
    try std.testing.expectEqualStrings("/system.slice/antfly.service", paths.v2.?);
    try std.testing.expectEqualStrings("/production/antfly", paths.v1_memory.?);
    try std.testing.expectEqualStrings(
        "/system.slice/worker..scope",
        parseCgroupPaths("0::/system.slice/worker..scope\n").v2.?,
    );
    try std.testing.expect(parseCgroupPaths("0::/safe/../escape\n").v2 == null);
}

test "cgroup mountinfo resolves roots and escaped paths" {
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
}

test "CPU capacity preserves fractional quotas and checks visible ancestors" {
    const paths = parseCgroupPaths("7:cpu,cpuacct:/tenant/worker\n");
    try std.testing.expectEqualStrings("/tenant/worker", paths.v1_cpu.?);
    var mounts = CgroupMounts{};
    parseCgroupMountInfoLine("42 25 0:30 /tenant /cpu rw - cgroup cgroup rw,memory,cpu,cpuacct", &mounts);
    try std.testing.expect(mounts.v1_cpu.valid());
    try std.testing.expectEqualStrings("/tenant", mounts.v1_cpu.root());
    try std.testing.expectEqualStrings("/cpu", mounts.v1_cpu.mountPoint());
    try std.testing.expectEqual(@as(?u64, 500), parseCpuMax("50000 100000\n"));
    try std.testing.expectEqual(@as(?u64, null), parseCpuMax("max 100000"));
    try std.testing.expectEqual(@as(?u64, null), parseCpuMax("50000 0"));
    try std.testing.expectEqual(@as(?u64, null), parseCpuMax("50000 100000 extra"));
    try std.testing.expectEqual(@as(?u64, null), quotaMillicpus("-1", "100000"));
    try std.testing.expectEqual(@as(usize, 1), (CpuCapacity{ .millicpus = 500 }).parallelism());
    try std.testing.expectEqual(@as(usize, 2), (CpuCapacity{ .millicpus = 2500 }).parallelism());
    const Fixture = struct {
        pub fn read(path: []const u8, _: []u8) ?[]const u8 {
            const files = .{
                .{ "/cpu/tenant/child/cpu.max", "max 100000" },
                .{ "/cpu/tenant/disabled/cgroup.type", "domain\n" },
                .{ "/cpu/tenant/cpu.max", "50000 100000" },
                .{ "/cpu/cpu.max", "200000 100000" },
                .{ "/cpu/tenant/child/cpu.cfs_quota_us", "150000\n" },
                .{ "/cpu/tenant/child/cpu.cfs_period_us", "100000\n" },
                .{ "/cpu/tenant/cpu.cfs_quota_us", "25000\n" },
                .{ "/cpu/tenant/cpu.cfs_period_us", "100000\n" },
                .{ "/cpu/cpu.cfs_quota_us", "-1\n" },
                .{ "/cpu/cpu.cfs_period_us", "100000\n" },
            };
            inline for (files) |file| if (std.mem.eql(u8, path, file[0])) return file[1];
            return null;
        }
    };
    const v2 = readCpuHierarchyWithReader("/cpu", "/subtree", "/subtree/tenant/child", .v2, Fixture.read).?;
    try std.testing.expectEqual(@as(u64, 500), v2.millicpus);
    try std.testing.expectEqual(EnvelopeSource.cgroup_v2, v2.source);
    const disabled = readCpuHierarchyWithReader("/cpu", "/subtree", "/subtree/tenant/disabled", .v2, Fixture.read).?;
    try std.testing.expectEqual(@as(u64, 500), disabled.millicpus);
    const v1 = readCpuHierarchyWithReader("/cpu", "/subtree", "/subtree/tenant/child", .v1, Fixture.read).?;
    try std.testing.expectEqual(@as(u64, 250), v1.millicpus);
    try std.testing.expectEqual(EnvelopeSource.cgroup_v1, v1.source);
    try std.testing.expectEqual(@as(?CpuCapacity, null), readCpuHierarchyWithReader("/cpu", "/subtree", "/outside", .v2, Fixture.read));
    // Exercise the host path too, so its platform-specific code is analyzed.
    try std.testing.expect(cpuCapacity().parallelism() >= 1);
}
