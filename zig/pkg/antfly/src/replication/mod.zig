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

//! Contracts shared by Antfly's replication engines.
pub const file_snapshot_artifact = @import("file_snapshot_artifact.zig");
pub const checkpoint = @import("replication_checkpoint");
pub const transport = @import("transport/mod.zig");
pub const write_outcome = @import("write_outcome.zig");
pub const read_admission = @import("read_admission.zig");
pub const application = @import("application.zig");
pub const snapshot_retention = @import("snapshot_retention.zig");
pub const handoff = @import("handoff.zig");
pub const request_identity = @import("request_identity.zig");
pub const return_export = @import("return_export.zig");
pub const return_image = @import("return_image.zig");
pub const peer_resolver = @import("peer_resolver.zig");
pub const applied_sink = @import("applied_sink.zig");
pub const hot_standby = @import("hot_standby/mod.zig");
