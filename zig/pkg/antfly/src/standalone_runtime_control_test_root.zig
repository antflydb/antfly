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

pub const runtime = @import("standalone/runtime.zig");
pub const inference_host = @import("antfly_inference_host");
pub const inference_client = @import("standalone/inference_client.zig");
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;

test {
    _ = @import("antfly_inference_worker_rpc");
    _ = @import("antfly_inference_worker_wire");
    _ = @import("antfly_inference_host").worker_module;
    _ = @import("antfly_inference_provider_failure");
    _ = runtime;
    _ = inference_host;
    _ = inference_client;
    _ = storage_backend_erased;
    _ = lsm_backend;
    _ = @import("data/native_initial_fk_retirement.zig");
    _ = @import("api/kernel_owner_source.zig");
    _ = @import("metadata/storage/apply_store.zig");
}

/// Linked fixtures keep table storage behind its control ABI.
pub const antfly_sources = @import("source_owner_control.zig");

// The fixture keeps table storage behind its native owner, but standalone
// still owns the lake publication coordinator used by these runtime paths.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
