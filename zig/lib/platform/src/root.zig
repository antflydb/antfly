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

pub const allocator = @import("allocator.zig");
pub const document_pipeline_metrics = @import("document_pipeline_metrics.zig");
pub const atomic = @import("atomic.zig");
pub const clock = @import("clock.zig");
pub const env = @import("env.zig");
pub const entropy = @import("entropy.zig");
pub const filesystem = @import("filesystem.zig");
pub const inference_process_supervisor = @import("inference_process_supervisor.zig");
pub const one_shot_process = @import("one_shot_process.zig");
pub const process = @import("process.zig");
pub const inference_settings = @import("inference_settings.zig");
pub const resource_policy = @import("resource_policy.zig");
pub const process_memory = @import("process_memory.zig");
pub const scratch = @import("scratch.zig");
pub const authenticated_stream = @import("authenticated_stream.zig");
pub const sync = @import("sync.zig");
pub const time = @import("time.zig");

/// Fiber backends adapted to the pinned Zig release Io interface.
pub const Evented = if (@import("std").Io.fiber.supported) switch (@import("builtin").os.tag) {
    .linux => @import("io_uring_compat.zig"),
    .macos => @import("dispatch_compat.zig"),
    else => @import("std").Io.Evented,
} else void;
