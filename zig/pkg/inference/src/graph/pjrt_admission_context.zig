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

//! The generation request borrows policy inputs even on builds that
//! omit the native PJRT executor and plugin client.
const std = @import("std");
const model_manager_mod = @import("../server/model_manager.zig");

pub const Context = struct {
    allocator: std.mem.Allocator,
    manager: *model_manager_mod.ModelManager,
    policy: ?model_manager_mod.ModelLoadPolicy = null,
    decode_steps_limit: ?usize = null,
    /// Reserve independent execution envelopes before fixing the CUDA pool.
    /// Runtime creation borrows one slot until that runtime releases its KV.
    runtime_capacity: usize = 1,
};
