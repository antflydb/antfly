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

//! One native codec implementation for runtime archives built together.
//! Only the decoder's existing C-layout state and caller-owned scratch
//! cross this boundary. Allocators, cancellation and sinks stay local.
const core = @import("core.zig");
const State = core.tPVMP4AudioDecoderExternal;
const Operation = *const fn (*State, *anyopaque) callconv(.c) c_int;
const root = @import("root");
const shared = @hasDecl(root, "antfly_shared_aacplus") and root.antfly_shared_aacplus;

fn initLocal(state: *State, memory: *anyopaque) callconv(.c) c_int {
    return core.PVMP4AudioDecoderInitLibrary(state, memory);
}

fn configureLocal(state: *State, memory: *anyopaque) callconv(.c) c_int {
    return core.PVMP4AudioDecoderConfig(state, memory);
}

fn decodeLocal(state: *State, memory: *anyopaque) callconv(.c) c_int {
    return core.PVMP4AudioDecodeFrame(state, memory);
}

const init_name = "antfly_aacplus_init_v1";
const config_name = "antfly_aacplus_configure_v1";
const decode_name = "antfly_aacplus_decode_v1";
pub const init = if (shared) @extern(Operation, .{ .name = init_name, .visibility = .hidden }) else core.PVMP4AudioDecoderInitLibrary;
pub const configure = if (shared) @extern(Operation, .{ .name = config_name, .visibility = .hidden }) else core.PVMP4AudioDecoderConfig;
pub const decode = if (shared) @extern(Operation, .{ .name = decode_name, .visibility = .hidden }) else core.PVMP4AudioDecodeFrame;

pub fn provide() void {
    @export(&initLocal, .{ .name = init_name, .visibility = .hidden });
    @export(&configureLocal, .{ .name = config_name, .visibility = .hidden });
    @export(&decodeLocal, .{ .name = decode_name, .visibility = .hidden });
}
