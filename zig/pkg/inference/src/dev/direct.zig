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

//! Direct model loading for the development CLI: manifest, tokenizer and the
//! architecture session, without the server's model manager, admission or
//! publication machinery.

const std = @import("std");
const build_options = @import("build_options");
const backends = @import("../backends/backends.zig");
const manifest_mod = @import("../models/manifest.zig");
const tokenizer_loader = @import("../models/tokenizer_loader.zig");
const session_factory = @import("../architectures/session_factory.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;

/// `--model <dir>` (anywhere) plus everything else in order.
pub const Args = struct {
    model: []const u8,
    rest: []const []const u8,

    pub fn parse(allocator: std.mem.Allocator, args: []const []const u8) !Args {
        var rest: std.ArrayListUnmanaged([]const u8) = .empty;
        errdefer rest.deinit(allocator);
        var model: ?[]const u8 = null;
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            if (std.mem.eql(u8, args[i], "--model")) {
                i += 1;
                if (i >= args.len) return error.MissingModel;
                model = args[i];
            } else try rest.append(allocator, args[i]);
        }
        const dir = model orelse {
            std.debug.print("--model <dir> is required\n", .{});
            return error.MissingModel;
        };
        return .{ .model = dir, .rest = try rest.toOwnedSlice(allocator) };
    }

    pub fn deinit(self: Args, allocator: std.mem.Allocator) void {
        allocator.free(self.rest);
    }
};

/// The common flags of the direct subcommands; positional arguments are kept.
pub const Common = struct {
    backend: backends.BackendType = default_backend,
    repeat: usize = 1,
    max_tokens: usize = 64,
    language: ?[]const u8 = null,
    raw: bool = false,
    positional: [32][]const u8 = undefined,
    positional_count: usize = 0,

    pub const default_backend: backends.BackendType = if (build_options.enable_metal) .metal else if (build_options.enable_cuda) .cuda else .native;

    pub fn parse(rest: []const []const u8) !Common {
        var result: Common = .{};
        var i: usize = 0;
        while (i < rest.len) : (i += 1) {
            const arg = rest[i];
            if (std.mem.eql(u8, arg, "--raw")) {
                result.raw = true;
                continue;
            }
            const value_flag = std.mem.eql(u8, arg, "--backend") or std.mem.eql(u8, arg, "--repeat") or
                std.mem.eql(u8, arg, "--max-tokens") or std.mem.eql(u8, arg, "--language");
            if (value_flag) {
                i += 1;
                if (i >= rest.len) return error.MissingArgument;
                const value = rest[i];
                if (std.mem.eql(u8, arg, "--backend")) {
                    result.backend = backends.BackendType.parse(value) orelse return error.InvalidBackend;
                } else if (std.mem.eql(u8, arg, "--repeat")) {
                    result.repeat = @max(1, try std.fmt.parseInt(usize, value, 10));
                } else if (std.mem.eql(u8, arg, "--max-tokens")) {
                    result.max_tokens = try std.fmt.parseInt(usize, value, 10);
                } else result.language = value;
            } else if (std.mem.startsWith(u8, arg, "--")) {
                std.debug.print("unknown flag: {s}\n", .{arg});
                return error.InvalidArguments;
            } else {
                if (result.positional_count == result.positional.len) return error.TooManyArguments;
                result.positional[result.positional_count] = arg;
                result.positional_count += 1;
            }
        }
        return result;
    }

    pub fn positionals(self: *const Common) []const []const u8 {
        return self.positional[0..self.positional_count];
    }
};

pub const Model = struct {
    allocator: std.mem.Allocator,
    dir: []const u8,
    manifest: manifest_mod.ModelManifest,
    tokenizers: tokenizer_loader.Loaded,
    session: backends.Session,
    load_ns: u64,

    /// Heap-allocated: the session and tokenizer may keep pointers into the
    /// manifest, so it must not move after they are made.
    pub fn open(allocator: std.mem.Allocator, io: std.Io, dir: []const u8, backend: backends.BackendType) !*Model {
        return openWith(allocator, io, dir, backend, null);
    }

    /// `open` with the session made by `create` (a backend's own session
    /// constructor) instead of from the manifest.
    pub fn openWith(allocator: std.mem.Allocator, io: std.Io, dir: []const u8, backend: backends.BackendType, create: ?*const fn (std.mem.Allocator, []const u8) anyerror!backends.Session) !*Model {
        const started = std.Io.Clock.awake.now(io);
        const self = try allocator.create(Model);
        errdefer allocator.destroy(self);
        self.allocator = allocator;
        self.dir = dir;
        self.manifest = try manifest_mod.loadFromDir(allocator, dir);
        errdefer self.manifest.deinit();
        const kind = try tokenizer_loader.select(allocator, dir, self.manifest);
        self.tokenizers = try tokenizer_loader.loadSelected(allocator, dir, &self.manifest, kind, .{});
        errdefer self.tokenizers.deinit(allocator);
        self.session = if (create) |make| try make(allocator, dir) else try session_factory.createSessionFromManifest(allocator, dir, &self.manifest, backend, .{}, .dynamic, null, null, false);
        // The server's session manager attaches its runtime Io, which gives
        // native compute its worker pool; measure the same configuration.
        session_factory.attachIo(self.session, io);
        self.load_ns = @intCast(started.durationTo(std.Io.Clock.awake.now(io)).nanoseconds);
        return self;
    }

    pub fn tokenizer(self: *const Model) Tokenizer {
        if (self.tokenizers.hf) |hf| return hf.tokenizer();
        return self.tokenizers.sp.?.tokenizer();
    }

    pub fn deinit(self: *Model) void {
        const allocator = self.allocator;
        self.session.close();
        self.tokenizers.deinit(allocator);
        self.manifest.deinit();
        allocator.destroy(self);
    }
};

pub fn elapsedMs(io: std.Io, started: std.Io.Timestamp) f64 {
    const ns: f64 = @floatFromInt(started.durationTo(std.Io.Clock.awake.now(io)).nanoseconds);
    return ns / std.time.ns_per_ms;
}
