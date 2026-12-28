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

// SPDX-License-Identifier: Apache-2.0

//! Test-only IO for a single voter fixture. Keep the original userdata so
//! all unrelated IO, including operations on peer threads, runs normally.
const std = @import("std");
const selected_name = @import("voter_wal.zig").selected_name;
const Io = std.Io;

pub const Failure = error{ NoSpaceLeft, DiskQuota };
pub const Barrier = enum { selector, directory };

const Injection = struct {
    barrier: Barrier,
    failure: Failure,
    selector: ?Io.File.Handle = null,
    synced: bool = false,
};

var base: *const Io.VTable = undefined;
threadlocal var pending: ?Injection = null;

/// Set up before starting any worker. The table must outlive all workers.
pub fn wrap(io: Io, table: *Io.VTable) Io {
    base = io.vtable;
    table.* = base.*;
    table.dirCreateFileAtomic = createAtomic;
    table.fileSync = sync;
    var wrapped = io;
    wrapped.vtable = table;
    return wrapped;
}

pub fn arm(barrier: Barrier, failure: Failure) void {
    std.debug.assert(pending == null);
    pending = .{ .barrier = barrier, .failure = failure };
}

pub fn disarm() void {
    pending = null;
}

pub fn fired() bool {
    return pending == null;
}

fn createAtomic(userdata: ?*anyopaque, dir: Io.Dir, path: []const u8, options: Io.Dir.CreateFileAtomicOptions) Io.Dir.CreateFileAtomicError!Io.File.Atomic {
    const atomic = try base.dirCreateFileAtomic(userdata, dir, path, options);
    if (pending) |*fault| {
        if (std.mem.eql(u8, path, selected_name)) fault.selector = atomic.file.handle;
    }
    return atomic;
}

fn sync(userdata: ?*anyopaque, file: Io.File) Io.File.SyncError!void {
    if (pending) |*fault| {
        // The only barrier following selector sync is the root directory
        // sync after rename. Earlier copied cursors can have the same size.
        if (fault.synced or fault.selector == file.handle) {
            if (fault.synced or fault.barrier == .selector) {
                const failure = fault.failure;
                pending = null;
                return failure;
            }
            try base.fileSync(userdata, file);
            fault.synced = true;
            return;
        }
    }
    try base.fileSync(userdata, file);
}
