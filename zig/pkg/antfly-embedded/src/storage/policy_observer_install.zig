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

//! Installs the storage policy observer where the storage mechanisms read it.
//! With a separately compiled engine archive that is the engine's own slot,
//! reached through its C ABI; otherwise it is this archive's slot. Control
//! roots (the API kernel) import this without any physical storage owner.
const observer = @import("../policy/observer.zig");

extern fn antfly_storage_engine_set_policy_observer_v1(table: ?*const observer.Observer) callconv(.c) void;

pub fn install(table: ?*const observer.Observer) void {
    if (comptime @import("engine_selection.zig").enabled) {
        antfly_storage_engine_set_policy_observer_v1(table);
    } else observer.set(table);
}
