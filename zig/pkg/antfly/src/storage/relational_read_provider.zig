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

//! Checked native retained-read capability across the hidden storage archive.
//! Every archive is linked by one compiler invocation; calls still validate
//! signature/layout contracts and translate error identities at the boundary.
const std = @import("std");
const native = @import("antfly_runtime_abi").native_abi;
const callbacks = @import("antfly_local_sources").runtime_callback_abi;
const errors = @import("antfly_runtime_abi").error_abi;
const types = @import("antfly_local_sources").storage_db_types;
pub const View = @import("antfly_local_sources").storage_relational_read_view.View;
pub const FrozenBinding = @import("antfly_local_sources").storage_db_relational_frozen_contract.Binding;
pub const Fence = @import("antfly_local_sources").storage_statement_read_fence.Fence;

/// A point-in-time diagnostic returned by the local storage owner. It
/// cannot keep a snapshot live, identify a route, or authorize a read.
pub const ReadStats = struct { store_id: [16]u8, retained_snapshots: usize };

pub const Provider = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    dispatch: Abi.Dispatch = Abi.local_dispatch,

    pub const VTable = struct {
        open: *const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, []const u8, types.ScanOptions) anyerror!View,
        read_stats: ?*const fn (*anyopaque) anyerror!?ReadStats = null,
        try_fence: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, types.ScanOptions) anyerror!?Fence = null,
        open_frozen: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, FrozenBinding, []const u8, []const u8, types.ScanOptions) anyerror!View = null,
    };
    const Abi = callbacks.Boundary(VTable);

    pub fn open(self: Provider, alloc: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: types.ScanOptions) !View {
        return Abi.call("open", self.dispatch, self.vtable.open, .{ self.ptr, alloc, table, from, to, opts });
    }

    /// Private retained snapshots use an independently verified generation
    /// binding. An archive view has no mutation or range-proof capabilities.
    pub fn openFrozen(self: Provider, alloc: std.mem.Allocator, table: []const u8, binding: FrozenBinding, from: []const u8, to: []const u8, opts: types.ScanOptions) !View {
        const open_frozen = self.vtable.open_frozen orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("open_frozen", self.dispatch, open_frozen, .{ self.ptr, alloc, table, binding, from, to, opts });
    }

    pub fn readStats(self: Provider) !?ReadStats {
        const stats = self.vtable.read_stats orelse return null;
        return Abi.call("read_stats", self.dispatch, stats, .{self.ptr});
    }

    pub fn tryFence(self: Provider, alloc: std.mem.Allocator, table: []const u8, opts: types.ScanOptions) !?Fence {
        const capture = self.vtable.try_fence orelse return error.SqlStatementSnapshotRequired;
        return Abi.call("try_fence", self.dispatch, capture, .{ self.ptr, alloc, table, opts });
    }
};

extern fn antfly_storage_owner_relational_read_provider(owner: ?*anyopaque, contract: *const native.TypeContract, output: *anyopaque) callconv(.c) errors.Status;

pub fn acquire(owner: ?*anyopaque) !Provider {
    var provider: Provider = undefined;
    const status = antfly_storage_owner_relational_read_provider(owner, &native.TypeContract.of(Provider), &provider);
    if (!status.isOk()) return errors.errorFromStatus(status);
    return provider;
}
