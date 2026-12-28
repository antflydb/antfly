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

//! Linux process supervisor for resident CUDA training. One launcher per
//! host. Only launchers use the TCP control channel. Tensors stay on NCCL.
const std = @import("std");
const c = std.c;
const parallel = @import("ops/cuda/data_parallel.zig");
const cluster = @import("finetune/training_rendezvous.zig");
const Allocator = std.mem.Allocator;
const Hash = std.crypto.hash.sha2.Sha256;
const Args = []const []const u8;
const eq = std.mem.eql;

const usage =
    \\cuda-train-launch --gpus N [--timeout SECONDS] [--startup-timeout SECONDS]
    \\  [--nodes N --node-rank INDEX --master-addr HOST --master-port PORT --job-id ID]
    \\  -- PATH/TO/TRAINER [TRAINER_ARGUMENTS...]
    \\Run one launcher on each Linux host. Node ranks start at zero.
    \\The scheduler's CUDA_VISIBLE_DEVICES order determines local GPU placement.
    \\Defaults are one node, one GPU, 120 seconds for startup and 86400 for training.
    \\
;

const Options = struct {
    gpus: u16 = 1,
    nodes: u16 = 1,
    node: u16 = 0,
    host: []const u8 = "",
    port: u16 = 0,
    job: []const u8 = "",
    timeout: u32 = 86400,
    startup: u32 = 120,
    command: Args = &.{},

    fn parse(args: Args) !Options {
        var opts: Options = .{};
        var i: usize = 0;
        var rank_set = false;
        while (i < args.len) : (i += 2) {
            const flag = args[i];
            if (eq(u8, flag, "--")) {
                opts.command = args[i + 1 ..];
                break;
            }
            if (i + 1 == args.len) return error.MissingArgument;
            const value = args[i + 1];
            if (eq(u8, flag, "--gpus")) {
                opts.gpus = try std.fmt.parseInt(u16, value, 10);
            } else if (eq(u8, flag, "--nodes")) {
                opts.nodes = try std.fmt.parseInt(u16, value, 10);
            } else if (eq(u8, flag, "--node-rank")) {
                opts.node = try std.fmt.parseInt(u16, value, 10);
                rank_set = true;
            } else if (eq(u8, flag, "--master-addr")) {
                opts.host = value;
            } else if (eq(u8, flag, "--master-port")) {
                opts.port = try std.fmt.parseInt(u16, value, 10);
            } else if (eq(u8, flag, "--job-id")) {
                opts.job = value;
            } else if (eq(u8, flag, "--timeout")) {
                opts.timeout = try std.fmt.parseInt(u32, value, 10);
            } else if (eq(u8, flag, "--startup-timeout")) {
                opts.startup = try std.fmt.parseInt(u32, value, 10);
            } else return error.UnknownOption;
        }
        if (opts.command.len == 0 or opts.gpus == 0 or opts.node >= opts.nodes or opts.timeout == 0 or opts.startup == 0 or opts.size() > std.math.maxInt(c_int)) return error.InvalidTrainingLaunch;
        if (opts.nodes > 1 and (!rank_set or opts.host.len == 0 or opts.port == 0 or opts.job.len == 0)) return error.IncompleteClusterConfiguration;
        if (opts.nodes == 1 and (opts.host.len != 0 or opts.port != 0)) return error.UnexpectedRendezvous;
        return opts;
    }

    fn size(self: Options) u32 {
        return @as(u32, self.gpus) * self.nodes;
    }
};

fn devices(a: Allocator, visible: ?[]const u8, count: usize) !Args {
    const result = try a.alloc([]const u8, count);
    if (visible) |mask| {
        var it = std.mem.splitScalar(u8, mask, ',');
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(a);
        var n: usize = 0;
        while (it.next()) |raw| {
            const device = std.mem.trim(u8, raw, " \t");
            if (device.len == 0 or eq(u8, device, "-1") or (try seen.getOrPut(a, device)).found_existing) return error.InvalidCudaMask;
            if (!std.mem.startsWith(u8, device, "GPU-") and !std.mem.startsWith(u8, device, "MIG-")) {
                if ((device.len > 1 and device[0] == '0') or std.mem.findNone(u8, device, "0123456789") != null) return error.InvalidCudaMask;
            }
            if (n < count) result[n] = try a.dupe(u8, device);
            n += 1;
        }
        if (n < count) return error.NotEnoughVisibleGPUs;
    } else {
        for (result, 0..) |*device, i| device.* = try std.fmt.allocPrint(a, "{d}", .{i});
    }
    return result;
}

fn hashFile(io: std.Io, hash: *Hash, path: []const u8) !void {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var bytes: [64 * 1024]u8 = undefined;
    var digest = Hash.init(.{});
    while (true) {
        const n = file.readStreaming(io, &.{&bytes}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        digest.update(bytes[0..n]);
    }
    hash.update(&digest.finalResult());
}

fn field(hash: *Hash, bytes: []const u8) void {
    hash.update(bytes);
    hash.update(&.{0});
}

fn fingerprint(a: Allocator, io: std.Io, opts: Options) ![32]u8 {
    const args = opts.command;
    const name = std.fs.path.basename(args[0]);
    const qwen = eq(u8, name, "antfly-inference-qwen4-train-cuda");
    const inkling = eq(u8, name, "antfly-inference-inkling2-train-cuda");
    const glide = eq(u8, name, "train-glide") or eq(u8, name, "train-decider");
    const gliner = eq(u8, name, "train-gliner25");
    const json = glide or gliner or eq(u8, name, "train-embeddinggemma2") or eq(u8, name, "train-gemma4-head");
    if (!json and !qwen and !inkling and !eq(u8, name, "cuda-collective-smoke")) return error.UnsupportedCudaTrainer;
    var hash = Hash.init(.{});
    field(&hash, "antfly-nccl-launch-v1");
    field(&hash, opts.job);
    hash.update(std.mem.asBytes(&std.mem.nativeToBig(u16, opts.nodes)));
    hash.update(std.mem.asBytes(&std.mem.nativeToBig(u16, opts.gpus)));
    field(&hash, name);
    try hashFile(io, &hash, args[0]);
    for (args[1..]) |arg| field(&hash, arg);
    if (inkling or qwen) {
        const start: usize = if (qwen) 2 else 1;
        if (args.len < start + 3 or (qwen and !eq(u8, args[1], "train"))) return error.ExpectedTrainingDataset;
        try hashFile(io, &hash, args[start + 1]);
        for (args[start + 3 ..], start + 3..) |arg, i| {
            if (eq(u8, arg, "--eval-dataset") or eq(u8, arg, "--resume-state") or (inkling and eq(u8, arg, "--next"))) {
                if (i + 1 == args.len) return error.MissingArgument;
                try hashFile(io, &hash, args[i + 1]);
            }
        }
    }
    if (json) {
        if (args.len < 2) return error.ExpectedTrainingJob;
        const raw = try std.Io.Dir.cwd().readFileAlloc(io, args[1], a, .limited(1 << 20));
        defer a.free(raw);
        hash.update(raw);
        if (gliner or glide) {
            const job = try std.json.parseFromSlice(struct {
                target: []const u8 = "decision",
                execution: []const u8 = "",
                train_file: ?[]const u8 = null,
                eval_file: ?[]const u8 = null,
            }, a, raw, .{ .ignore_unknown_fields = true });
            defer job.deinit();
            if (gliner and !eq(u8, job.value.execution, "resident_cuda")) return error.ExpectedResidentCuda;
            if (glide) {
                if (!eq(u8, job.value.target, "decision") and !eq(u8, job.value.target, "vision")) return error.InvalidGlideTarget;
                try hashFile(io, &hash, job.value.train_file orelse return error.MissingTrainFile);
                try hashFile(io, &hash, job.value.eval_file orelse return error.MissingEvalFile);
            }
        }
    }
    return hash.finalResult();
}

const Workers = struct {
    pids: []c.pid_t,
    first: u32,

    fn start(self: Workers, init: std.process.Init, opts: Options, mask: Args, id: parallel.Id) !void {
        const env = init.environ_map;
        const a = init.arena.allocator();
        try env.put("WORLD_SIZE", try std.fmt.allocPrint(a, "{d}", .{opts.size()}));
        try env.put("LOCAL_WORLD_SIZE", try std.fmt.allocPrint(a, "{d}", .{mask.len}));
        // Re-enter this binary briefly to set up the direct child's Linux
        // parent-death signal before replacing it with the actual trainer.
        const argv = try a.alloc([]const u8, opts.command.len + 3);
        argv[0] = try std.process.executablePathAlloc(init.io, a);
        argv[1] = "--exec-worker";
        argv[2] = try std.fmt.allocPrint(a, "{d}", .{c.getpid()});
        @memcpy(argv[3..], opts.command);
        try env.put("ANTFLY_NCCL_ID", &std.fmt.bytesToHex(id.bytes, .lower));
        for (mask, 0..) |device, local| {
            const rank = self.first + local;
            try env.put("RANK", try std.fmt.allocPrint(a, "{d}", .{rank}));
            try env.put("LOCAL_RANK", try std.fmt.allocPrint(a, "{d}", .{local}));
            try env.put("CUDA_VISIBLE_DEVICES", device);
            const child = try std.process.spawn(init.io, .{
                .argv = argv,
                .exe = .{ .path = .cwd() },
                .environ_map = env,
                .pgid = 0,
                .stdin = .ignore,
            });
            self.pids[local] = child.id.?;
            std.log.info("training rank {d}/{d} node {d} local GPU {s} pid {d}", .{ rank, opts.size(), opts.node, device, child.id.? });
        }
    }

    fn finished(self: Workers) !bool {
        var done = true;
        for (self.pids, 0..) |*pid, i| {
            if (pid.* == 0) continue;
            var status: c_int = 0;
            const result = c.waitpid(pid.*, &status, c.W.NOHANG);
            if (result < 0 and std.posix.errno(result) != .INTR) return error.WorkerWaitFailed;
            if (result <= 0) {
                done = false;
                continue;
            }
            pid.* = 0;
            if (status != 0) {
                const raw: u32 = @bitCast(status);
                std.log.err("rank {d} failed (exit {d}, signal {d})", .{ self.first + i, c.W.EXITSTATUS(raw), raw & 127 });
                return error.TrainingWorkerFailed;
            }
        }
        return done;
    }

    fn abort(self: Workers) void {
        for (self.pids) |pid| if (pid > 0) {
            _ = c.kill(-pid, .TERM);
        };
        for (0..20) |_| {
            if (self.finished() catch false) return;
            _ = c.poll(&.{}, 0, 100);
        }
        for (self.pids) |pid| if (pid > 0) {
            _ = c.kill(-pid, .KILL);
            while (true) {
                const result = c.waitpid(pid, null, 0);
                if (result >= 0 or std.posix.errno(result) != .INTR) break;
            }
        };
    }
};

pub fn main(init: std.process.Init) !void {
    const a = init.arena.allocator();
    const args = try init.minimal.args.toSlice(a);
    if (args.len >= 4 and eq(u8, args[1], "--exec-worker")) {
        if (init.environ_map.get("ANTFLY_NCCL_ID") == null) return error.MissingNcclId;
        const parent = try std.fmt.parseInt(c.pid_t, args[2], 10);
        // Check after arming to close the spawn race. The setting survives
        // exec and is correctly cleared for a trainer's own supervised child.
        if (c.prctl(@backingInt(std.os.linux.PR.SET_PDEATHSIG), @as(c_ulong, @backingInt(c.SIG.KILL)), @as(c_ulong, 0), @as(c_ulong, 0), @as(c_ulong, 0)) != 0 or c.getppid() != parent)
            return error.TrainingLauncherLost;
        return std.process.replace(init.io, .{ .argv = args[3..], .exe = .{ .path = .cwd() } });
    }
    if (args.len == 1 or eq(u8, args[1], "--help")) {
        std.debug.print("{s}", .{usage});
        if (args.len == 1) return error.MissingTrainingCommand;
        return;
    }
    const opts = Options.parse(args[1..]) catch |err| {
        std.debug.print("{s}", .{usage});
        return err;
    };
    if (init.environ_map.get("ANTFLY_NCCL_ID") != null) return error.NestedTrainingLaunch;
    const mask = try devices(a, init.environ_map.get("CUDA_VISIBLE_DEVICES"), opts.gpus);
    const identity = try fingerprint(a, init.io, opts);
    cluster.installSignals();
    var lib = try std.DynLib.open("libnccl.so.2");
    // NCCL owns a background bootstrap thread until the ranks connect.
    // On errors let process teardown retire the library with that thread.
    const pids = try a.alloc(c.pid_t, mask.len);
    @memset(pids, 0);
    const workers = Workers{ .pids = pids, .first = @as(u32, opts.node) * opts.gpus };
    errdefer workers.abort();
    var job = try cluster.Job.init(a, init.io, opts.nodes, opts.node, opts.host, opts.port, opts.startup, identity, &lib);
    defer job.deinit();
    try workers.start(init, opts, mask, job.id);
    const deadline = job.now() + @as(i64, opts.timeout) * 1000;
    while (true) {
        if (try job.progress(try workers.finished(), deadline)) return;
    }
}

test "native training maps local ordinals and preserves scheduler UUID masks" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("1", (try devices(a, null, 2))[1]);
    try std.testing.expectEqualStrings("5", (try devices(a, "5,3", 2))[0]);
    try std.testing.expectEqualStrings("GPU-b", (try devices(a, "GPU-a, GPU-b", 2))[1]);
    try std.testing.expectEqualStrings("MIG-a", (try devices(a, "MIG-a,MIG-b", 2))[0]);
    for ([_][]const u8{ "", "-1", "0,0", "0,01", "1,", "a", "1,,2" }) |mask| {
        try std.testing.expectError(error.InvalidCudaMask, devices(a, mask, 2));
    }
    try std.testing.expectError(error.NotEnoughVisibleGPUs, devices(a, "1", 2));
}

test "native training requires complete host configuration and an explicit worker command" {
    try std.testing.expectError(error.IncompleteClusterConfiguration, Options.parse(&.{ "--nodes", "2", "--", "trainer" }));
    try std.testing.expectError(error.InvalidTrainingLaunch, Options.parse(&.{ "--gpus", "0", "--", "trainer" }));
    try std.testing.expectError(error.InvalidTrainingLaunch, Options.parse(&.{ "--nodes", "2", "--node-rank", "2", "--", "trainer" }));
    try std.testing.expectError(error.InvalidTrainingLaunch, Options.parse(&.{ "--timeout", "0", "--", "trainer" }));
    try std.testing.expectError(error.InvalidTrainingLaunch, Options.parse(&.{ "--gpus", "4" }));
    const opts = try Options.parse(&.{ "--nodes", "2", "--node-rank", "1", "--gpus", "4", "--master-addr", "host", "--master-port", "2030", "--job-id", "run", "--", "train-glide", "file" });
    try std.testing.expectEqual(8, opts.size());
    try std.testing.expectEqualStrings("file", opts.command[1]);
}

test "native preflight binds trainer, arguments, dataset, resume state and launch topology" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    const dataset = try std.fs.path.join(a, &.{ root, "train.jsonl" });
    const state = try std.fs.path.join(a, &.{ root, "state" });
    for ([_][]const u8{ "antfly-inference-qwen4-train-cuda", "antfly-inference-inkling2-train-cuda" }) |name| {
        for ([_][]const u8{ name, "train.jsonl", "state" }) |path| try tmp.dir.writeFile(io, .{ .sub_path = path, .data = "before" });
        const binary = try std.fs.path.join(a, &.{ root, name });
        var args = [_][]const u8{ binary, "train", "model", dataset, "out", "--resume-state", state };
        const start: usize = if (std.mem.indexOf(u8, name, "qwen4") != null) 0 else 1;
        args[start] = binary;
        var opts = Options{ .command = args[start..] };
        var before = try fingerprint(a, io, opts);
        for ([_][]const u8{ name, "train.jsonl", "state" }) |path| {
            try tmp.dir.writeFile(io, .{ .sub_path = path, .data = "after" });
            const after = try fingerprint(a, io, opts);
            try std.testing.expect(!std.meta.eql(before, after));
            before = after;
        }
        opts.gpus = 2;
        try std.testing.expect(!std.meta.eql(before, try fingerprint(a, io, opts)));
        opts.gpus = 1;
        if (start == 1) {
            const sweep = [_][]const u8{ binary, "model", dataset, "out", "--next", state, "out2" };
            const first = try fingerprint(a, io, .{ .command = &sweep });
            try tmp.dir.writeFile(io, .{ .sub_path = "state", .data = "changed next dataset" });
            try std.testing.expect(!std.meta.eql(first, try fingerprint(a, io, .{ .command = &sweep })));
            try tmp.dir.writeFile(io, .{ .sub_path = "state", .data = "after" });
        }
        args[4] = "other";
        try std.testing.expect(!std.meta.eql(before, try fingerprint(a, io, opts)));
    }
}

test "native launcher accepts vision jobs and checks their inputs before loading NCCL" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    const job = try std.fs.path.join(a, &.{ root, "config" });
    try tmp.dir.writeFile(io, .{ .sub_path = "config", .data = "{\"target\":\"vision\"}" });
    inline for (.{ "train-glide", "train-decider", "train-gliner25" }, .{ error.MissingTrainFile, error.MissingTrainFile, error.ExpectedResidentCuda }) |name, err| {
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "trainer" });
        const binary = try std.fs.path.join(a, &.{ root, name });
        try std.testing.expectError(err, fingerprint(a, io, .{ .command = &.{ binary, job } }));
    }
    const binary = try std.fs.path.join(a, &.{ root, "train-glide" });
    const split = try std.fs.path.join(a, &.{ root, "rows" });
    const bytes = try std.json.Stringify.valueAlloc(a, .{ .target = "vision", .train_file = split, .eval_file = split }, .{});
    try tmp.dir.writeFile(io, .{ .sub_path = "config", .data = bytes });
    try tmp.dir.writeFile(io, .{ .sub_path = "rows", .data = "first" });
    const opts = Options{ .command = &.{ binary, job } };
    const original = try fingerprint(a, io, opts);
    try tmp.dir.writeFile(io, .{ .sub_path = "rows", .data = "other" });
    const changed = try fingerprint(a, io, opts);
    try std.testing.expect(!std.mem.eql(u8, &original, &changed));
    try std.testing.expectError(error.UnsupportedCudaTrainer, fingerprint(a, io, .{ .command = &.{"unknown"} }));
}
