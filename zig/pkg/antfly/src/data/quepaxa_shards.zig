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

//! Local lifecycle of a table voter. The data server owns the listener,
//! placement authority, and the shared application and storage owners.
const std = @import("std");
const replica = @import("quepaxa_replica.zig");
const table = @import("quepaxa_table.zig");
const transport = @import("../raft/transport/mod.zig");
const resolver = @import("../replication/peer_resolver.zig");
const CatalogIdentity = @import("../metadata/api.zig").CatalogIdentity;

pub const Host = struct {
    pub const Replica = replica.Replica(3);

    alloc: std.mem.Allocator,
    io: std.Io,
    key: [32]u8,
    router: replica.Router,
    endpoints: resolver.MemoryPeerResolver,
    executor: transport.StdHttpExecutor,
    mutex: std.Io.Mutex = .init,
    table_host: ?*table.TableHost = null,
    // Retain classification after draining an assignment. An unavailable
    // QuePaxa replica must never fall through to a Raft proposal or read.
    groups: std.AutoHashMapUnmanaged(u64, Mount) = .empty,
    next_mount_generation: u64 = 1,

    const Mount = struct {
        replica: ?*Replica = null,
        generation: u64 = 0,
    };

    pub fn init(a: std.mem.Allocator, io: std.Io, key: [32]u8) !*Host {
        const host = try a.create(Host);
        host.* = .{
            .alloc = a,
            .io = io,
            .key = key,
            .router = .{ .alloc = a, .io = io },
            .endpoints = .init(a),
            .executor = transport.StdHttpExecutor.init(a, .{ .resolve_before_connect = true }),
        };
        return host;
    }

    pub fn bind(self: *Host, node: u64, catalog: CatalogIdentity) !*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.table_host) |host| {
            if (host.node != node or host.metadata_group != catalog.metadata_group_id or
                !std.mem.eql(u8, &host.metadata_incarnation, &catalog.metadata_incarnation))
                return error.CatalogGenerationChanged;
            return host;
        }
        const host = try self.alloc.create(table.TableHost);
        host.* = .{
            .alloc = self.alloc,
            .io = self.io,
            .node = node,
            .metadata_group = catalog.metadata_group_id,
            .metadata_incarnation = catalog.metadata_incarnation,
        };
        self.table_host = host;
        return host;
    }

    pub const Route = union(enum) {
        raft,
        unavailable,
        mounted: *table.TableHost,
    };

    pub fn route(self: *Host, group: u64) Route {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return .raft;
        return if (entry.replica != null) .{ .mounted = self.table_host.? } else .unavailable;
    }

    /// Changes on every mount, including a reopen of the same storage root.
    pub fn localMountGeneration(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return null;
        return if (mount.replica != null) mount.generation else null;
    }

    pub fn initialChildReplicaId(self: *Host, group: u64, generation: u64) !u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return error.GenerationAdmissionPending;
        if (mount.generation != generation) return error.GenerationAdmissionPending;
        const opened = mount.replica orelse return error.GenerationAdmissionPending;
        if (opened.mount.binding.fk_reservation == null) return error.InitialChildPublicationChanged;
        return @as(u64, @intCast(opened.log.local)) + 1;
    }

    pub fn remember(self: *Host, group: u64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = try self.groups.getOrPut(self.alloc, group);
        if (!entry.found_existing) entry.value_ptr.* = .{};
    }

    pub fn publish(self: *Host, group: u64, opened: *Replica) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group).?;
        std.debug.assert(entry.replica == null);
        entry.* = .{ .replica = opened, .generation = self.next_mount_generation };
        self.next_mount_generation += 1;
    }

    pub fn mountedGroups(self: *Host, a: std.mem.Allocator) ![]u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var groups: std.ArrayListUnmanaged(u64) = .empty;
        errdefer groups.deinit(a);
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica != null) try groups.append(a, entry.key_ptr.*);
        }
        return groups.toOwnedSlice(a);
    }

    pub fn retire(self: *Host, group: u64) void {
        self.mutex.lockUncancelable(self.io);
        const opened = if (self.groups.getPtr(group)) |entry| blk: {
            const value = entry.replica;
            entry.* = .{};
            break :blk value;
        } else null;
        self.mutex.unlock(self.io);
        if (opened) |value| value.deinit();
    }

    /// The reconciliation owner has confirmed persisted Raft placement for
    /// an authorized return. Drain the previous mount before releasing its
    /// routing reservation.
    pub fn releaseReturnedRoute(self: *Host, group: u64) void {
        self.retire(group);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.groups.get(group)) |entry| {
            if (entry.replica == null) _ = self.groups.remove(group);
        }
    }

    /// Call after stopping reconciliation and draining the listeners.
    pub fn deinit(self: *Host) void {
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica) |mounted| mounted.deinit();
        }
        self.groups.deinit(self.alloc);
        if (self.table_host) |host| {
            host.deinit();
            self.alloc.destroy(host);
        }
        self.router.deinit();
        self.executor.deinit();
        self.endpoints.deinit();
        @memset(&self.key, 0);
        self.alloc.destroy(self);
    }
};
