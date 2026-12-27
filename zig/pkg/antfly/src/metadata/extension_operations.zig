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

//! Transport-neutral metadata extension lifecycle operations.

const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const extension_domain = @import("../extensions/mod.zig");

const lifecycle = @import("../extensions/lifecycle.zig");
const Allocator = std.mem.Allocator;
const Context = operation.RequestContext;
const Installed = extension_domain.InstalledExtension;

/// One entry point for a complete lifecycle attempt. A backend that loses
/// its conditional proposal must repeat the plan against a fresh snapshot.
pub const Mutation = union(enum) {
    install: struct { name: []const u8, request: extension_domain.InstallExtensionRequest },
    update: struct { name: []const u8, request: extension_domain.UpdateExtensionRequest },
    drop: struct { name: []const u8, request: extension_domain.DropExtensionRequest },
    enable: []const u8,
    disable: []const u8,
    configure: struct { name: []const u8, request: extension_domain.ConfigureExtensionRequest },
    restore: struct {
        installed: []const Installed,
        members: []const extension_domain.ExtensionMember,
        dependencies: []const extension_domain.ExtensionDependency,
    },
};

pub fn apply(session: anytype, a: Allocator, mutation: Mutation) !?Installed {
    switch (mutation) {
        .install => |op| return try lifecycle.installOnService(session, a, op.name, op.request),
        .update => |op| return try lifecycle.updateOnService(session, a, op.name, op.request),
        .drop => |op| try lifecycle.dropOnService(session, a, op.name, op.request),
        .enable => |name| return try lifecycle.enableOnService(session, a, name),
        .disable => |name| return try lifecycle.disableOnService(session, a, name),
        .configure => |op| return try lifecycle.configureOnService(session, a, op.name, op.request),
        .restore => |op| try lifecycle.restoreOnService(session, op.installed, op.members, op.dependencies),
    }
    return null;
}

pub const Submit = *const fn (*anyopaque, Allocator, Context, Mutation) anyerror!?Installed;

pub fn forService(comptime Service: type) Submit {
    return struct {
        fn submit(ptr: *anyopaque, a: Allocator, ctx: Context, mutation: Mutation) !?Installed {
            try ctx.ensureActive();
            return @import("catalog_session.zig").PublicCall(Service).invoke(ptr, ctx, apply, .{ a, mutation });
        }
    }.submit;
}

pub const Operations = struct {
    ptr: *anyopaque,
    submit: ?Submit,

    fn execute(self: Operations, a: Allocator, ctx: Context, mutation: Mutation) !?Installed {
        try ctx.ensureActive();
        const call = self.submit orelse return error.UnsupportedOperation;
        return call(self.ptr, a, ctx, mutation);
    }

    fn installedResult(self: Operations, a: Allocator, ctx: Context, mutation: Mutation) !Installed {
        return (try self.execute(a, ctx, mutation)) orelse error.MetadataMutationOutcomeUnknown;
    }

    pub fn install(self: Operations, a: Allocator, ctx: Context, name: []const u8, request: extension_domain.InstallExtensionRequest) !Installed {
        return self.installedResult(a, ctx, .{ .install = .{ .name = name, .request = request } });
    }

    pub fn update(self: Operations, a: Allocator, ctx: Context, name: []const u8, request: extension_domain.UpdateExtensionRequest) !Installed {
        return self.installedResult(a, ctx, .{ .update = .{ .name = name, .request = request } });
    }

    pub fn drop(self: Operations, a: Allocator, ctx: Context, name: []const u8, request: extension_domain.DropExtensionRequest) !void {
        _ = try self.execute(a, ctx, .{ .drop = .{ .name = name, .request = request } });
    }

    pub fn enable(self: Operations, a: Allocator, ctx: Context, name: []const u8) !Installed {
        return self.installedResult(a, ctx, .{ .enable = name });
    }

    pub fn disable(self: Operations, a: Allocator, ctx: Context, name: []const u8) !Installed {
        return self.installedResult(a, ctx, .{ .disable = name });
    }

    pub fn configure(self: Operations, a: Allocator, ctx: Context, name: []const u8, request: extension_domain.ConfigureExtensionRequest) !Installed {
        return self.installedResult(a, ctx, .{ .configure = .{ .name = name, .request = request } });
    }

    pub fn restore(self: Operations, a: Allocator, ctx: Context, installed: []const Installed, members: []const extension_domain.ExtensionMember, dependencies: []const extension_domain.ExtensionDependency) !void {
        _ = try self.execute(a, ctx, .{ .restore = .{ .installed = installed, .members = members, .dependencies = dependencies } });
    }
};

test "metadata extension operations stop canceled requests before mutation" {
    const FakeSource = struct {
        calls: usize = 0,

        fn submit(ptr: *anyopaque, _: Allocator, _: Context, _: Mutation) !?Installed {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return null;
        }
    };

    var source = FakeSource{};
    const operations = Operations{ .ptr = &source, .submit = FakeSource.submit };
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, operations.restore(std.testing.allocator, .{
        .cancellation = operation.CancellationToken.fromAtomic(&canceled),
    }, &.{}, &.{}, &.{}));
    try std.testing.expectEqual(@as(usize, 0), source.calls);
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, operations.enable(std.testing.allocator, .{}, "records"));
    try std.testing.expectEqual(@as(usize, 1), source.calls);
}
