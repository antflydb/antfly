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

//! Checked native callback trampoline for hidden static runtime archives.
//!
//! The data plane deliberately remains zero-copy and native because all units
//! are compiled and statically linked by one Zig invocation. Every foreign call
//! carries a versioned method/signature/layout contract; the owning unit checks
//! it before interpreting a pointer. Errors use the language-neutral status
//! ABI, and allocator ownership uses runtime_memory_abi at explicit owner ABIs.

const std = @import("std");
const error_abi = @import("runtime_error_abi.zig");
const native_abi = @import("runtime_native_abi.zig");

test "boundary dispatcher preserves readiness and storage contention across runtime units" {
    const VTable = struct {
        query: *const fn (*const anyerror) anyerror!u64,
    };
    const TestBoundary = Boundary(VTable);
    const Callbacks = struct {
        fn query(err: *const anyerror) anyerror!u64 {
            return err.*;
        }

        fn foreignDispatch(
            contract: *const native_abi.CallContract,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) callconv(.c) error_abi.Status {
            return TestBoundary.local_dispatch(contract, callback, args, output);
        }
    };
    for ([_]anyerror{ error.MetricNotReady, error.MetricStale, error.FileBusy, error.WouldBlock, error.RelationalCheckViolation, error.SqlStatementReadUnavailable, error.TransactionPrepareAbortedUnavailable, error.PreDispatchDecisionAdmissionUnavailable, error.ShardWorkChanged, error.MissingAgentPlacement, error.StreamWriteFailed }) |err| {
        try std.testing.expectError(err, TestBoundary.call("query", &Callbacks.foreignDispatch, &Callbacks.query, .{&err}));
        try std.testing.expectError(err, TestBoundary.callRemote("query", &Callbacks.foreignDispatch, &Callbacks.query, .{&err}));
    }
}

pub const CallbackDispatch = *const fn (
    contract: *const native_abi.CallContract,
    callback: *const anyopaque,
    args: *const anyopaque,
    output: ?*anyopaque,
) callconv(.c) error_abi.Status;

/// A single request/reply callback shared by separately compiled owners.
/// Instantiate the dispatch pointer where the owner registers the callback,
/// so the owner's Zig error numbers never reach the caller.
pub fn RequestPort(comptime Request: type, comptime Context: type, comptime Reply: type) type {
    return struct {
        ptr: *anyopaque,
        invoke_fn: *const fn (*anyopaque, std.mem.Allocator, Request, Context) anyerror!Reply,
        boundary_dispatch: Bridge.Dispatch = Bridge.local_dispatch,

        const Self = @This();
        const Bridge = Boundary(struct { invoke: @FieldType(Self, "invoke_fn") });

        pub fn invoke(self: Self, a: std.mem.Allocator, request: Request, context: Context) !Reply {
            return Bridge.call("invoke", self.boundary_dispatch, self.invoke_fn, .{ self.ptr, a, request, context });
        }
    };
}

test "request port preserves owner admission and mutation outcomes across compiled units" {
    const Port = RequestPort(u64, u64, u64);
    const Owner = struct {
        failure: ?anyerror = null,

        fn invoke(raw: *anyopaque, _: std.mem.Allocator, request: u64, context: u64) anyerror!u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.failure) |err| return err;
            return request + context;
        }

        fn foreignDispatch(
            contract: *const native_abi.CallContract,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) callconv(.c) error_abi.Status {
            return Port.Bridge.local_dispatch(contract, callback, args, output);
        }
    };
    var owner = Owner{};
    const port: Port = .{ .ptr = &owner, .invoke_fn = Owner.invoke, .boundary_dispatch = Owner.foreignDispatch };
    try std.testing.expectEqual(@as(u64, 42), try port.invoke(std.testing.allocator, 39, 3));
    for ([_]anyerror{
        error.NotLeader,
        error.StorageOwnerAdmissionPending,
        error.MetadataUnavailable,
        error.NativePrimaryRetired,
        error.InvalidNativePrimaryReadiness,
        error.RaftBatchWriteOutcomeUnknown,
        error.ManagedWriteOutcomeUnknown,
        error.ManagedWriteSuperseded,
        error.ManagedPrivateValueTooLarge,
    }) |err| {
        owner.failure = err;
        try std.testing.expectError(err, port.invoke(std.testing.allocator, 39, 3));
    }
}

pub fn Boundary(comptime VTable: type) type {
    return BoundaryImpl(VTable);
}

fn BoundaryImpl(comptime VTable: type) type {
    return struct {
        const Self = @This();

        pub const Dispatch = CallbackDispatch;

        pub const local_dispatch: Dispatch = &dispatchLocal;

        comptime {
            native_abi.assertUniqueMethodIds(VTable);
        }

        pub fn call(
            comptime field_name: []const u8,
            dispatch: Dispatch,
            callback: anytype,
            args: anytype,
        ) CallReturn(@TypeOf(callback)) {
            // Only source-local callbacks need the local Zig error fast path.
            // Foreign engine consumers must not instantiate this dispatcher's
            // methods and native layouts merely to compare its address.
            if (dispatch == local_dispatch) {
                const Args = std.meta.ArgsTuple(functionType(@TypeOf(callback)));
                const typed_args: Args = args;
                return @call(.auto, callback, typed_args);
            }
            return callRemote(field_name, dispatch, callback, args);
        }

        /// Caller-only half of a compiled boundary. Unlike `call`, this never
        /// references local_dispatch, so only the invoked method's contracts
        /// and argument/result adapters are analyzed in foreign consumers.
        pub fn callRemote(
            comptime field_name: []const u8,
            dispatch: Dispatch,
            callback: anytype,
            args: anytype,
        ) CallReturn(@TypeOf(callback)) {
            const Callback = @TypeOf(callback);
            const Function = functionType(Callback);
            const Args = std.meta.ArgsTuple(Function);
            const Payload = payloadType(Callback);
            if (!@hasField(VTable, field_name))
                @compileError("unknown boundary vtable field: " ++ field_name);
            var typed_args: Args = args;

            if (Payload == void) {
                const contract = native_abi.CallContract.of(field_name, Callback, Args, Payload);
                const status = dispatch(
                    &contract,
                    @ptrCast(callback),
                    @ptrCast(&typed_args),
                    null,
                );
                if (!status.isOk()) return error_abi.errorFromStatus(status);
                return;
            }

            var output: Payload = undefined;
            const contract = native_abi.CallContract.of(field_name, Callback, Args, Payload);
            const status = dispatch(
                &contract,
                @ptrCast(callback),
                @ptrCast(&typed_args),
                @ptrCast(&output),
            );
            if (!status.isOk()) return error_abi.errorFromStatus(status);
            return output;
        }

        fn CallReturn(comptime Callback: type) type {
            return anyerror!payloadType(Callback);
        }

        fn dispatchLocal(
            contract: *const native_abi.CallContract,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) callconv(.c) error_abi.Status {
            @setEvalBranchQuota(64 * @typeInfo(VTable).@"struct".field_names.len);
            if (contract.version != native_abi.abi_version)
                return error_abi.statusFromError(error.UnsupportedVersion);
            const info = @typeInfo(VTable).@"struct";
            inline for (info.field_names, info.field_types) |reflected_name, Field| {
                if (contract.method_id == native_abi.stableId(reflected_name)) {
                    if (comptime isCallbackField(Field)) {
                        const Callback = callbackType(Field);
                        const Function = functionType(Callback);
                        const Args = std.meta.ArgsTuple(Function);
                        const Payload = payloadType(Callback);
                        const expected = native_abi.CallContract.of(reflected_name, Callback, Args, Payload);
                        if (!contract.matches(expected))
                            return error_abi.statusFromError(error.InvalidArgument);
                        return invoke(reflected_name, Field, callback, args, output);
                    }
                    return error_abi.statusFromError(error.InvalidArgument);
                }
            }
            return error_abi.statusFromError(error.InvalidArgument);
        }

        fn invoke(
            comptime field_name: []const u8,
            comptime Field: type,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) error_abi.Status {
            const Callback = callbackType(Field);
            const Function = functionType(Callback);
            const Args = std.meta.ArgsTuple(Function);
            const Return = @typeInfo(Function).@"fn".return_type orelse
                @compileError("boundary callback must have a return type");
            const Payload = payloadType(Callback);
            const typed_callback: Callback = @ptrCast(@alignCast(callback));
            const typed_args: *const Args = @ptrCast(@alignCast(args));

            if (Payload == void) {
                if (@typeInfo(Return) == .error_union) {
                    @call(.auto, typed_callback, typed_args.*) catch |err| {
                        logUntransportableError(field_name, err);
                        return error_abi.statusFromError(err);
                    };
                } else {
                    @call(.auto, typed_callback, typed_args.*);
                }
                return .ok;
            }

            const value = if (@typeInfo(Return) == .error_union)
                @call(.auto, typed_callback, typed_args.*) catch |err| {
                    logUntransportableError(field_name, err);
                    return error_abi.statusFromError(err);
                }
            else
                @call(.auto, typed_callback, typed_args.*);
            const typed_output: *Payload = @ptrCast(@alignCast(output orelse
                return error_abi.statusFromError(error.InvalidArgument)));
            typed_output.* = value;
            return .ok;
        }

        fn logUntransportableError(comptime field_name: []const u8, err: anyerror) void {
            if (error_abi.errorHasStableDetail(err)) return;
            // Compilation-local Zig error identities cannot cross the native
            // runtime ABI. Preserve the behavioral fallback on the caller,
            // but always retain the owning callback and original error in the
            // server log so a missing stable classification is actionable.
            std.log.err(
                "runtime callback returned untransportable error method={s} err={s}",
                .{ field_name, @errorName(err) },
            );
        }

        fn callbackType(comptime Field: type) type {
            return switch (@typeInfo(Field)) {
                .optional => |optional| optional.child,
                else => Field,
            };
        }

        fn isCallbackField(comptime Field: type) bool {
            const Callback = switch (@typeInfo(Field)) {
                .optional => |optional| optional.child,
                else => Field,
            };
            return switch (@typeInfo(Callback)) {
                .pointer => |pointer| @typeInfo(pointer.child) == .@"fn",
                else => false,
            };
        }

        fn functionType(comptime Callback: type) type {
            return switch (@typeInfo(Callback)) {
                .pointer => |pointer| pointer.child,
                else => @compileError("boundary callback must be a function pointer"),
            };
        }

        fn payloadType(comptime Callback: type) type {
            const function = @typeInfo(functionType(Callback)).@"fn";
            const Return = function.return_type orelse
                @compileError("boundary callback must have a return type");
            return switch (@typeInfo(Return)) {
                .error_union => |error_union| error_union.payload,
                else => Return,
            };
        }
    };
}

test "graph descriptor epoch rejects legacy callbacks before dereferencing payloads" {
    try std.testing.expect(native_abi.abi_version > 11);
    const Table = struct { keys: ?[]const []const u8, name: []const u8 };
    const Statement = struct { tables: []const Table };
    const Callback = *const fn (*const Statement) anyerror!void;
    const TestBoundary = BoundaryImpl(struct { open_cypher_statement: Callback });
    const Args = std.meta.ArgsTuple(@typeInfo(Callback).pointer.child);
    for ([_]u32{ 10, 11 }) |version| {
        var legacy = native_abi.CallContract.of("open_cypher_statement", Callback, Args, void);
        legacy.version = version;
        legacy.function.version = version;
        legacy.arguments.version = version;
        legacy.output.version = version;
        const status = TestBoundary.dispatchLocal(&legacy, @ptrFromInt(1), @ptrFromInt(1), null);
        try std.testing.expectEqual(error.UnsupportedVersion, error_abi.errorFromStatus(status));
    }
}

test "boundary dispatcher preserves local calls and maps cross-unit calls" {
    const TestVTable = struct {
        value: *const fn (*u32, u32) anyerror!u32,
        fail: ?*const fn (*u32) anyerror!void = null,
        retryable_fail: ?*const fn (*u32) anyerror!void = null,
        ambiguous_fail: ?*const fn (*u32) anyerror!void = null,
        durability_pending: ?*const fn (*u32) anyerror!void = null,
    };
    const TestBoundary = BoundaryImpl(TestVTable);
    const callbacks = struct {
        fn value(ptr: *u32, addend: u32) anyerror!u32 {
            return ptr.* + addend;
        }
        fn fail(_: *u32) anyerror!void {
            return error.Conflict;
        }

        fn privateFail(_: *u32) anyerror!void {
            return error.UnitPrivateError;
        }

        fn retryableFail(_: *u32) anyerror!void {
            return error.ProposalDropped;
        }

        fn readIndexTimeout(_: *u32) anyerror!void {
            return error.ReadIndexTimeout;
        }

        fn noRowPolicy(_: *u32) anyerror!void {
            return error.RowPolicyCatalogChanged;
        }

        fn storageBusy(_: *u32) anyerror!void {
            return error.StorageBusy;
        }

        fn distributedQueryUnavailable(_: *u32) anyerror!void {
            return error.DistributedQueryUnavailable;
        }

        fn localJoinWorker(_: *u32) anyerror!void {
            return error.JoinWorkerOwnedLocally;
        }

        fn malformedGeneratedToolArguments(_: *u32) anyerror!void {
            return error.InvalidGeneratedToolArguments;
        }

        fn storageReadUnavailable(_: *u32) anyerror!void {
            return error.StorageReadTemporarilyUnavailable;
        }

        fn concurrencyUnavailable(_: *u32) anyerror!void {
            return error.ConcurrencyUnavailable;
        }

        fn topologyUpgradeRequired(_: *u32) anyerror!void {
            return error.TableTopologyProtocolUpgradeRequired;
        }

        fn indexGenerationMismatch(_: *u32) anyerror!void {
            return error.IndexGenerationMismatch;
        }

        fn ambiguousFail(_: *u32) anyerror!void {
            return error.MetadataMutationOutcomeUnknown;
        }

        fn durabilityPending(_: *u32) anyerror!void {
            return error.HASyncCommitWouldBlock;
        }

        fn foreignDispatch(
            contract: *const native_abi.CallContract,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) callconv(.c) error_abi.Status {
            return TestBoundary.local_dispatch(contract, callback, args, output);
        }

        fn rejectingDispatch(
            contract: *const native_abi.CallContract,
            callback: *const anyopaque,
            args: *const anyopaque,
            output: ?*anyopaque,
        ) callconv(.c) error_abi.Status {
            var incompatible = contract.*;
            incompatible.arguments.size += 1;
            return TestBoundary.local_dispatch(&incompatible, callback, args, output);
        }
    };

    var base: u32 = 40;
    try std.testing.expectEqual(
        @as(u32, 42),
        try TestBoundary.call("value", TestBoundary.local_dispatch, &callbacks.value, .{ &base, 2 }),
    );
    try std.testing.expectError(
        error.Conflict,
        TestBoundary.call("fail", TestBoundary.local_dispatch, &callbacks.fail, .{&base}),
    );
    try std.testing.expectError(
        error.UnitPrivateError,
        TestBoundary.call("fail", TestBoundary.local_dispatch, &callbacks.privateFail, .{&base}),
    );
    @import("antfly_test_error_logs").expectErrorLogs(1);
    try std.testing.expectError(
        error.RuntimeBoundaryFailure,
        TestBoundary.call("fail", &callbacks.foreignDispatch, &callbacks.privateFail, .{&base}),
    );
    try std.testing.expectError(
        error.ProposalDropped,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.retryableFail, .{&base}),
    );
    try std.testing.expectError(
        error.JoinWorkerOwnedLocally,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.localJoinWorker, .{&base}),
    );
    try std.testing.expectError(
        error.ReadIndexTimeout,
        TestBoundary.call("fail", &callbacks.foreignDispatch, &callbacks.readIndexTimeout, .{&base}),
    );
    try std.testing.expectError(
        error.RowPolicyCatalogChanged,
        TestBoundary.call("fail", &callbacks.foreignDispatch, &callbacks.noRowPolicy, .{&base}),
    );
    try std.testing.expectError(
        error.StorageBusy,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.storageBusy, .{&base}),
    );
    try std.testing.expectError(
        error.DistributedQueryUnavailable,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.distributedQueryUnavailable, .{&base}),
    );
    try std.testing.expectError(
        error.InvalidGeneratedToolArguments,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.malformedGeneratedToolArguments, .{&base}),
    );
    try std.testing.expectError(
        error.StorageReadTemporarilyUnavailable,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.storageReadUnavailable, .{&base}),
    );
    try std.testing.expectError(
        error.ConcurrencyUnavailable,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.concurrencyUnavailable, .{&base}),
    );
    try std.testing.expectError(
        error.TableTopologyProtocolUpgradeRequired,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.topologyUpgradeRequired, .{&base}),
    );
    try std.testing.expectError(
        error.IndexGenerationMismatch,
        TestBoundary.call("retryable_fail", &callbacks.foreignDispatch, &callbacks.indexGenerationMismatch, .{&base}),
    );
    try std.testing.expectError(
        error.MetadataMutationOutcomeUnknown,
        TestBoundary.call("ambiguous_fail", &callbacks.foreignDispatch, &callbacks.ambiguousFail, .{&base}),
    );
    try std.testing.expectError(
        error.HASyncCommitWouldBlock,
        TestBoundary.call("durability_pending", &callbacks.foreignDispatch, &callbacks.durabilityPending, .{&base}),
    );
    try std.testing.expectError(
        error.InvalidArgument,
        TestBoundary.call("value", &callbacks.rejectingDispatch, &callbacks.value, .{ &base, 2 }),
    );
}

test "time series callback transport canonicalizes aggregation query failures" {
    const VTable = struct { query: *const fn (*const anyerror) anyerror!u64 };
    const TestBoundary = Boundary(VTable);
    const Callbacks = struct {
        fn query(failure: *const anyerror) anyerror!u64 {
            return failure.*;
        }
    };
    const cases = [_]struct { original: anyerror, expected: anyerror }{
        .{ .original = error.InvalidAggregation, .expected = error.InvalidQueryRequest },
        .{ .original = error.UnsupportedAggregation, .expected = error.UnsupportedQueryRequest },
        .{ .original = error.OutOfMemory, .expected = error.OutOfMemory },
        .{ .original = error.Timeout, .expected = error.Timeout },
    };
    for (cases) |case| {
        try std.testing.expectError(case.expected, TestBoundary.callRemote("query", TestBoundary.local_dispatch, &Callbacks.query, .{&case.original}));
    }
}

test "windowed retry rejections survive foreign callback dispatch" {
    const callbacks = struct {
        fn write(failure: *const anyerror) anyerror!void {
            return failure.*;
        }
    };
    const TestBoundary = Boundary(struct { write: *const fn (*const anyerror) anyerror!void });
    for ([_]anyerror{ error.RequestExpired, error.RequestFromFuture, error.WrongRequestScope }) |failure| {
        try std.testing.expectError(failure, TestBoundary.callRemote("write", TestBoundary.local_dispatch, &callbacks.write, .{&failure}));
    }
}
