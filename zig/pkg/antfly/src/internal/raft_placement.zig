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

pub const max_request_bytes = 256;
pub const Request = struct {
    group_id: u64,
    node_id: u64,
    prior_to_exit: u64 = 0,
};

/// Ordinary encrypted data replicas only. The process owns the service,
/// placement cache and both locks for the lifetime of the HTTP listener.
pub const Reader = struct {
    ptr: *anyopaque,
    read_fn: @FieldType(VTable, "read"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct {
        read: *const fn (*anyopaque, std.mem.Allocator, Request) anyerror![]u8,
    };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn read(self: Reader, alloc: std.mem.Allocator, request: Request) ![]u8 {
        return Boundary.call("read", self.boundary_dispatch, self.read_fn, .{ self.ptr, alloc, request });
    }

    pub fn bind(server: anytype) Reader {
        const Adapter = struct {
            fn read(ptr: *anyopaque, a: std.mem.Allocator, request: Request) ![]u8 {
                const self: @TypeOf(server) = @ptrCast(@alignCast(ptr));
                // Reconciliation serializes placement replacement and takes
                // the Raft lock inside it. Never wait on a busy control pass.
                if (!self.data_raft_reconcile_mutex.tryLock()) return error.PlacementNotReady;
                defer self.data_raft_reconcile_mutex.unlock();
                const intent = for (self.last_data_raft_local_intents) |intent| {
                    if (intent.record.group_id == request.group_id) break intent;
                } else return error.UnknownGroup;
                if (intent.record.local_node_id != request.node_id) return error.PlacementIdentityMismatch;
                if (!self.data_raft_mutex.tryLock()) return error.PlacementNotReady;
                defer self.data_raft_mutex.unlock();
                const raft = self.data_raft orelse return error.PlacementNotReady;
                const provider = raft.host.owned_wal_replica_provider orelse return error.PlacementNotReady;
                const status = raft.host.http_host.host.raftStatus(request.group_id) orelse return error.UnknownGroup;
                const view = try provider.placementAt(status, intent, request.prior_to_exit);
                // Both voter arrays are borrowed. Serialize before releasing
                // either lock, then let HTTP own the resulting bytes.
                return std.json.Stringify.valueAlloc(a, view, .{});
            }
        };
        return .{ .ptr = server, .read_fn = Adapter.read };
    }
};
