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

//! Apache physical engine and public C API, compiled once for native consumers.
// Only the VOPR archive variant imports the driver's hidden clock.
pub const vopr_scheduler_clock = @hasDecl(@import("capi_build_options"), "vopr_scheduler_clock") and @import("capi_build_options").vopr_scheduler_clock;
pub const antfly_tables = @import("antfly_runtime_tables").native;
pub const antfly_sources = @import("source_owner_storage.zig");
pub const runtime_impl = @import("capi_embedded_root.zig");
comptime {
    @import("storage/db/operation_trace.zig").provideState();
    _ = @import("capi/db.zig");
    _ = @import("storage/engine_exports.zig");
}
