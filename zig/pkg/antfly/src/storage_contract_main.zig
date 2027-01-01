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

//! Process fixture for the offline storage CLI on memory-limited builders.
const std = @import("std");

// This executable runs the physical file codecs without the native engine
// archive. Use the same operation counters and worker state as the codecs.
comptime {
    if (@import("storage_engine_options").shared_storage_core)
        @import("antfly_local_sources").storage_db_operation_trace.provideState();
}

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    if (!std.mem.eql(u8, args.next() orelse return error.InvalidArguments, "storage")) return error.InvalidArguments;
    const kind = args.next() orelse return error.InvalidArguments;
    // Exercise the production standby writer without starting a full HA pair.
    if (std.mem.eql(u8, kind, "fixture-auth-seed")) {
        const keyring = args.next() orelse return error.InvalidArguments;
        const fault = args.next();
        if (fault != null and args.next() != null) return error.InvalidArguments;
        const seed =
            \\{"format_version":1,"generation":"auth-seed-1","entries":[
            \\{"namespace":"usermgr_casbin","key_base64":"cDo6dGVzdA==","value_base64":"eA=="},
            \\{"namespace":"usermgr_users","key_base64":"dXNlcnBhc3M6dGVzdA==","value_base64":"eA=="}]}
        ;
        var body = seed.*;
        if (fault) |kind_name| {
            if (std.mem.eql(u8, kind_name, "generation")) {
                body[std.mem.indexOf(u8, seed, "auth-seed-1").?] = 'z';
            } else if (std.mem.eql(u8, kind_name, "deletion")) {
                // A pending deletion is never a transferable credential.
                const index = std.mem.lastIndexOf(u8, seed, "eA==").?;
                @memcpy(body[index..][0..4], "IQ==");
            } else return error.InvalidArguments;
        }
        var buffer: [8192]u8 = undefined;
        var writer = std.Io.File.stdout().writer(init.io, &buffer);
        try @import("storage/hot_standby/seed_topology.zig").writeAuthArtifact(init.gpa, init.io, &writer.interface, keyring, "auth-seed-1", &body);
        return writer.interface.flush();
    }
    try @import("cmd/storage.zig").runLocalStorage(init, kind, &args);
}
