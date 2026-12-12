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
const http = @import("antfly_local_sources").common_http_http_common;
pub const peer_route = "/quepaxa/v1/peer";

/// Routes a single host's inbound requests to borrowed QuePaxa peers. Each
/// peer owns its own serialization and authenticates the original request.
pub fn Router(comptime wire: type) type {
    return struct {
        const Self = @This();
        const Entry = struct {
            endpoint: http.RequestExecutor,
            generation: u64,
            serial: std.Io.Mutex = .init,
            active: usize = 0,
            retiring: bool = false,
            drained: std.Io.Condition = .init,
        };
        alloc: std.mem.Allocator,
        io: std.Io,
        mutex: std.Io.Mutex = .init,
        last_generation: u64 = 0,
        entries: std.AutoHashMapUnmanaged(wire.Route, *Entry) = .empty,

        /// Stop the listener and finish lifecycle operations before deinit.
        pub fn deinit(self: *Self) void {
            var iter = self.entries.valueIterator();
            while (iter.next()) |entry| {
                std.debug.assert(entry.*.active == 0 and !entry.*.retiring);
                self.alloc.destroy(entry.*);
            }
            self.entries.deinit(self.alloc);
            self.* = undefined;
        }

        fn key(peer: anytype) wire.Route {
            const cfg = &peer.log.config;
            return .{ .node = cfg.node, .group = cfg.group, .epoch = cfg.epoch };
        }

        /// Valid for the lifetime of the router. Capturing the route and its
        /// mount generation avoids dereferencing a retired or reused peer.
        pub const Registration = struct {
            router: *Self,
            route_id: wire.Route,
            generation: u64,

            /// Stop inbound admission and drain the calls admitted by this mount.
            /// Local application callers and background workers drain separately.
            pub fn unmount(reg: Registration) !void {
                const router = reg.router;
                router.mutex.lockUncancelable(router.io);
                defer router.mutex.unlock(router.io);
                const entry = router.entries.get(reg.route_id) orelse return error.PeerNotMounted;
                if (entry.generation != reg.generation) return error.PeerNotMounted;
                if (entry.retiring) return error.PeerRetiring;
                entry.retiring = true;
                while (entry.active != 0) entry.drained.waitUncancelable(router.io, &router.mutex);
                std.debug.assert(router.entries.remove(reg.route_id));
                router.alloc.destroy(entry);
            }
        };

        /// Keep the peer, its configuration identity and its WAL live until
        /// the registration drains or the listener and router shut down.
        pub fn mount(self: *Self, peer: anytype) !Registration {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const id = key(peer);
            if (self.entries.contains(id)) return error.PeerAlreadyMounted;
            const generation = try std.math.add(u64, self.last_generation, 1);
            const entry = try self.alloc.create(Entry);
            errdefer self.alloc.destroy(entry);
            entry.* = .{ .endpoint = peer.executor(), .generation = generation };
            try self.entries.put(self.alloc, id, entry);
            self.last_generation = generation;
            return .{ .router = self, .route_id = id, .generation = generation };
        }

        pub fn executor(self: *Self) http.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute, .supports_concurrent_requests = supportsConcurrent } };
        }

        fn supportsConcurrent(_: *const anyopaque) bool {
            return true;
        }

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, req.uri, peer_route)) return .{ .status = 404 };
            if (req.method != .POST) return .{ .status = 405 };
            const id = wire.routeHint(req.body) catch return .{ .status = 400 };
            const entry = blk: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                const entry = self.entries.get(id) orelse return .{ .status = 404 };
                if (entry.retiring) return .{ .status = 503 };
                entry.active += 1;
                break :blk entry;
            };
            defer {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                entry.active -= 1;
                if (entry.retiring and entry.active == 0) entry.drained.signal(self.io);
            }
            if (entry.endpoint.supportsConcurrentRequests()) return entry.endpoint.execute(a, req);
            try entry.serial.lock(self.io);
            defer entry.serial.unlock(self.io);
            return entry.endpoint.execute(a, req);
        }
    };
}
