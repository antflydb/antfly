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

//! One hidden, statically linked compiler per native product. The caller owns
//! the allocator and takes the immutable parse arena only on success. Binding
//! catalog objects and evaluating rows never use this interface.
const std = @import("std");
const ast = @import("ast.zig");
const compiler = @import("compiler.zig");
const Contract = @import("antfly_runtime_abi").native_abi.TypeContract;
const Error = compiler.Error;
pub const enabled = @import("antfly_sql_grammar").linked;

const symbol = "antfly_sql_compile_v1";
const Kind = enum(u8) { statement, scalar, tenant, _ };
const Interrupt = enum(u8) { active, canceled, query_canceled };
const Status = enum(u8) {
    ok,
    incompatible,
    OutOfMemory,
    Canceled,
    QueryCanceled,
    InvalidSqlSyntax,
    UnsupportedSqlShape,
    SqlPartitionUniqueKeyMissing,
    SqlLimitExceeded,
    InvalidSqlParameter,
    InvalidSqlNumber,
    DuplicateSqlColumn,
    DuplicateSqlAssignment,
    SqlInvalidUnicodeEscape,
    SqlInvalidTextEncoding,
    SqlInvalidParameterValue,
    SqlInvalidTextRepresentation,
    SqlNumericOutOfRange,
    SqlInvalidFunctionDefinition,
    SqlInvalidTableDefinition,
    SqlTriggerDeclaredArguments,
    SqlTriggerSqlLanguage,
    InvalidSqlTriggerDefinition,

    fn encode(err: Error) Status {
        return switch (err) {
            inline else => |specific| @field(Status, @errorName(specific)),
        };
    }

    fn check(status: Status) Error!void {
        switch (status) {
            .ok => {},
            .incompatible => return error.UnsupportedSqlShape,
            inline else => |value| return @field(Error, @tagName(value)),
        }
    }
};

const Layout = extern struct {
    allocator: Contract = Contract.of(std.mem.Allocator),
    limits: Contract = Contract.of(compiler.Limits),
    diagnostic: Contract = Contract.of(compiler.Diagnostic),
    // Compiler and clients are always built from the same source revision.
    // Include the discriminants of the two recursive syntax trees. Their
    // anonymous payload types cannot be named in a native TypeContract.
    statement_tags: Contract = Contract.of(@typeInfo(ast.Statement).@"union".tag_type.?),
    scalar_tags: Contract = Contract.of(@typeInfo(ast.Scalar).@"union".tag_type.?),
    statement: Contract = Contract.of(compiler.Compiled),
    scalar: Contract = Contract.of(compiler.CompiledScalar),
    tenant: Contract = Contract.of(compiler.TenantPlacement),
    status: Contract = Contract.of(Status),
};
// Fold the revision, type identities and field layouts once per archive.
fn fingerprint(layout: Layout) u64 {
    @setEvalBranchQuota(4000);
    // A Zig allocator vtable is callable only by the same backend.
    // The C entry point must reject mismatches before invoking it.
    var id: u64 = 0xcbf29ce484222325 ^ @as(u64, @backingInt(@import("builtin").zig_backend));
    inline for (@typeInfo(Layout).@"struct".field_names) |item| {
        inline for (@typeInfo(Contract).@"struct".field_names) |field| {
            id = (id ^ @field(@field(layout, item), field)) *% 0x100000001b3;
        }
    }
    return id;
}
const expected = fingerprint(.{});
const Request = extern struct {
    layout: u64,
    kind: Kind,
    allocator: *const anyopaque,
    bytes: [*]const u8,
    len: usize,
    limits: *const anyopaque,
    diagnostic: *anyopaque,
    output: *anyopaque,
    control: ?*const anyopaque,
    poll: *const fn (*const anyopaque) callconv(.c) Interrupt,

    fn checkpoint(raw: *anyopaque) @import("sql_parser").lexer.Interrupted!void {
        const req: *const Request = @ptrCast(@alignCast(raw));
        switch (req.poll(req.control.?)) {
            .active => {},
            .canceled => return error.Canceled,
            .query_canceled => return error.QueryCanceled,
        }
    }
};

fn poll(raw: *const anyopaque) callconv(.c) Interrupt {
    const control: *const compiler.WorkControl = @ptrCast(@alignCast(raw));
    control.checkpoint(control.ptr) catch |err| return switch (err) {
        error.Canceled => .canceled,
        error.QueryCanceled => .query_canceled,
    };
    return .active;
}

pub inline fn invoke(comptime T: type, allocator: std.mem.Allocator, sql: []const u8, limits: compiler.Limits, diagnostic: *compiler.Diagnostic, control: ?compiler.WorkControl) Error!T {
    const run = @extern(*const fn (*const Request) callconv(.c) Status, .{ .name = symbol, .visibility = .hidden });
    diagnostic.* = .{};
    var output: T = undefined;
    const result = run(&.{
        .layout = expected,
        .kind = if (T == compiler.Compiled) .statement else if (T == compiler.CompiledScalar) .scalar else if (T == ?compiler.TenantPlacement) .tenant else @compileError("unknown SQL result"),
        .allocator = &allocator,
        .bytes = sql.ptr,
        .len = sql.len,
        .limits = &limits,
        .diagnostic = diagnostic,
        .output = &output,
        .control = if (control) |*c| c else null,
        .poll = poll,
    });
    try result.check();
    return output;
}

pub fn provide() void {
    if (enabled) @compileError("SQL compiler cannot call itself through its client");
    @export(&runOwned, .{ .name = symbol, .visibility = .hidden });
}

fn runOwned(req: *const Request) callconv(.c) Status {
    if (req.layout != expected) return .incompatible;
    const allocator: *const std.mem.Allocator = @ptrCast(@alignCast(req.allocator));
    const limits: *const compiler.Limits = @ptrCast(@alignCast(req.limits));
    const diagnostic: *compiler.Diagnostic = @ptrCast(@alignCast(req.diagnostic));
    const control: ?compiler.WorkControl = if (req.control == null) null else .{ .ptr = @ptrCast(@constCast(req)), .checkpoint = Request.checkpoint };
    const sql = req.bytes[0..req.len];
    switch (req.kind) {
        .statement => {
            const out: *compiler.Compiled = @ptrCast(@alignCast(req.output));
            out.* = @call(.always_inline, compiler.compileDiagnosticControlled, .{ allocator.*, sql, limits.*, diagnostic, control }) catch |err| return .encode(err);
        },
        .scalar => {
            const out: *compiler.CompiledScalar = @ptrCast(@alignCast(req.output));
            out.* = @call(.always_inline, compiler.compileScalarControlled, .{ allocator.*, sql, limits.*, control }) catch |err| return .encode(err);
        },
        .tenant => {
            const out: *?compiler.TenantPlacement = @ptrCast(@alignCast(req.output));
            out.* = compiler.tenantPlacement(allocator.*, sql) catch |err| return .encode(err);
        },
        else => return .incompatible,
    }
    return .ok;
}

test "native SQL client checks layout before touching the request payload" {
    var stale: Layout = .{};
    stale.scalar_tags.layout_id ^= 1;
    var request: Request = undefined;
    request.layout = fingerprint(stale);
    try std.testing.expectEqual(Status.incompatible, runOwned(&request));
}
