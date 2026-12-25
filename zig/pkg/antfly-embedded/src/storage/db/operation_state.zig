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

// The server links storage, HTTP and distributed execution as separate
// compilation units. A module global would give each its own collector.
// Coalesce hidden accessors in the final image. The symbols are private
// to this build and never interpose across independently loaded libraries.
const builtin = @import("builtin");

pub fn shared(comptime name: []const u8, comptime T: type, comptime initial: T, comptime per_thread: bool) type {
    return struct {
        var process_value: T = initial;
        threadlocal var thread_value: T = initial;

        fn address() callconv(.c) *T {
            return if (per_thread) &thread_value else &process_value;
        }

        pub fn get() *T {
            if (comptime builtin.object_format != .elf and builtin.object_format != .macho) return address();
            comptime {
                @export(&address, .{ .name = name, .linkage = .weak, .visibility = .hidden });
            }
            return @extern(*const @TypeOf(address), .{ .name = name })();
        }
    };
}
