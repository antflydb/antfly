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

//! Stable runtime interface to release metadata. Importing this module never
//! adds the version value or its object to an archive's compilation inputs.
extern fn antfly_build_info_version(length: *usize) [*]const u8;

pub fn version() []const u8 {
    // Unit tests exercise metadata consumers with a deterministic value. The
    // release object belongs only to binaries that report a release version.
    if (@import("builtin").is_test) return "test";
    var length: usize = undefined;
    const pointer = antfly_build_info_version(&length);
    return pointer[0..length];
}

/// Metal uses the main bundle identity for its on-disk shader cache. Embed
/// the identity in standalone macOS executables so it survives CLI renames.
pub fn embedMacosBundleIdentity(comptime identifier: []const u8) void {
    const builtin = @import("builtin");
    if (builtin.os.tag != .macos or builtin.is_test) return;
    const Info = struct {
        const plist linksection("__TEXT,__info_plist,regular,no_dead_strip") = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>" ++
            "<plist version=\"1.0\"><dict><key>CFBundleIdentifier</key><string>" ++
            identifier ++ "</string></dict></plist>").*;
    };
    @export(&Info.plist, .{ .name = "antfly_macos_bundle_info" });
}
