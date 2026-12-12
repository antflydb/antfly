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

//! One mounted group's command submission contract. Receipts describe the
//! original invocation. An accepted index alone cannot identify a committed
//! command after failover. Replay identity is provided by the mounted engine.
pub const Guarantee = enum { accepted, committed, applied, result };
pub const Command = struct {
    /// QuePaxa binds this ID to the exact bytes. Raft may recognize an imported receipt.
    request_id: u128,
    bytes: []const u8,
};
pub const AcceptedProposal = struct { accepted_index: u64 };
pub const CommittedCommand = struct { committed_index: u64 };
pub const AppliedCommand = struct { applied_index: u64 };
pub const CommandResult = struct {
    applied_index: u64,
    /// Set only for a confirmed, deterministic state-machine rejection.
    rejection: ?anyerror = null,
    /// This rejection was witnessed without ordered primary row effects.
    primary_effect_absent: bool = false,

    pub fn requireSuccess(self: CommandResult) !u64 {
        if (self.rejection) |err| return err;
        return self.applied_index;
    }
};

pub fn Receipt(comptime guarantee: Guarantee) type {
    return switch (guarantee) {
        .accepted => AcceptedProposal,
        .committed => CommittedCommand,
        .applied => AppliedCommand,
        .result => CommandResult,
    };
}

/// Borrow the mounted backend. The caller chooses its guarantee at compile
/// time and can select the engine at runtime without changing receipt types.
pub const GroupWriter = struct {
    ptr: *anyopaque,
    methods: *const Methods,

    fn Callback(comptime guarantee: Guarantee) type {
        return *const fn (*anyopaque, Command) anyerror!Receipt(guarantee);
    }

    const Methods = struct {
        accepted: Callback(.accepted),
        committed: Callback(.committed),
        applied: Callback(.applied),
        result: Callback(.result),
    };

    fn callback(comptime Pointer: type, comptime guarantee: Guarantee) Callback(guarantee) {
        return struct {
            fn submit(ptr: *anyopaque, command: Command) anyerror!Receipt(guarantee) {
                const backend: Pointer = @ptrCast(@alignCast(ptr));
                return backend.write(guarantee, command);
            }
        }.submit;
    }

    pub fn bind(backend: anytype) GroupWriter {
        const Pointer = @TypeOf(backend);
        const Adapter = struct {
            const methods: Methods = .{
                .accepted = callback(Pointer, .accepted),
                .committed = callback(Pointer, .committed),
                .applied = callback(Pointer, .applied),
                .result = callback(Pointer, .result),
            };
        };
        return .{ .ptr = backend, .methods = &Adapter.methods };
    }

    pub fn write(self: GroupWriter, comptime guarantee: Guarantee, command: Command) !Receipt(guarantee) {
        return @field(self.methods, @tagName(guarantee))(self.ptr, command);
    }
};
