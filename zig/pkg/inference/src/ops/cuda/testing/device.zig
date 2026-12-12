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

//! Device availability for CUDA tests.

/// Maps a CUDA initialization error for a test: without a driver or device the
/// test skips, unless ANTFLY_REQUIRE_CUDA_TESTS=1 requires hardware, in which
/// case the original error fails it. Every other error passes through.
pub fn unavailable(err: anyerror) anyerror {
    return switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_REQUIRE_CUDA_TESTS", false)) err else error.SkipZigTest,
        else => err,
    };
}
