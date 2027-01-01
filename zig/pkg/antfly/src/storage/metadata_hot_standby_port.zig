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

//! Creator-owned hot standby publication for the compiled metadata store. No Primary,
//! allocator, file, or Io implementation is dereferenced across this boundary.
const callback = @import("antfly_local_sources").runtime_callback_abi;

const outbox = @import("antfly_local_sources").storage_db_durable_outbox;

/// Keep the policy and physical store pins by value. The owner never borrows
/// publisher-owned slot names or an allocator across this callback.
pub const Identity = struct {
    next_lsn: u64,
    recovery: [outbox.RecoveryBinding.wire_len]u8,
};
pub const VTable = struct {
    lock: *const fn (*anyopaque) anyerror!void,
    unlock: *const fn (*anyopaque) void,
    check: *const fn (*anyopaque) anyerror!void,
    identity: *const fn (*anyopaque) anyerror!Identity,
    /// On success retain the promotion lock until the native outbox deletion
    /// is durable. On error release every acquired lock and retain the outbox.
    publish_and_lock: *const fn (*anyopaque, []const u8, bool) anyerror!void,
};
pub const Boundary = callback.Boundary(VTable);
pub const Port = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    has_mirror: bool,

    pub fn lock(self: Port) !void {
        try Boundary.call("lock", self.dispatch, self.vtable.lock, .{self.ptr});
    }
    pub fn unlock(self: Port) void {
        Boundary.call("unlock", self.dispatch, self.vtable.unlock, .{self.ptr}) catch @panic("metadata hot standby callback ABI mismatch");
    }
    pub fn check(self: Port) !void {
        try Boundary.call("check", self.dispatch, self.vtable.check, .{self.ptr});
    }
    pub fn identity(self: Port) !Identity {
        return Boundary.call("identity", self.dispatch, self.vtable.identity, .{self.ptr});
    }
    pub fn publishAndLock(self: Port, bytes: []const u8, wait_for_apply: bool) !void {
        try Boundary.call("publish_and_lock", self.dispatch, self.vtable.publish_and_lock, .{ self.ptr, bytes, wait_for_apply });
    }
};
