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

const std = @import("std");
test {
    try built_architectures.skipUnless(.embedding_gemma2);
    std.testing.refAllDecls(@import("ops/cuda/cublaslt.zig"));
    std.testing.refAllDecls(@import("ops/cuda/families/embedding_gemma2/global.zig"));
    std.testing.refAllDecls(@import("backends/embedding_gemma2_cuda.zig"));
    std.testing.refAllDecls(@import("ops/cuda/retained_execution_cache.zig"));
    std.testing.refAllDecls(@import("ops/cuda/families/embedding_gemma2/policy.zig"));
    std.testing.refAllDecls(@import("models/embedding_gemma2_identity.zig"));
}

const built_architectures = @import("architectures/built.zig");
