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

//! Providers for the internal calls used by API, distributed and serverless
//! archives. A standalone fixture linking the API archive supplies these too.

/// Keep providers and consumers on the same policy. Linux benefits from
/// shared immutable tables, but measured slower calls across archive boundaries.
pub const enabled = @import("builtin").os.tag == .macos;

// A decoder call covers an entire frame. Share this coarse operation on
// both native platforms without changing the small-function policy above.
pub const share_audio = switch (@import("builtin").os.tag) {
    .macos, .linux => true,
    else => false,
};

pub const share_metadata = switch (@import("builtin").os.tag) {
    .macos, .linux => true,
    else => false,
};

pub fn provide() void {
    if (share_metadata) @import("antfly_local_sources").sql_scalar.provideFunctionMetadata();
    if (share_audio) {
        const audio = @import("inference_audio");
        audio.aacplus.provideNativeDecoder();
        if (audio.mp3.synthesis.share_native) audio.mp3.synthesis.provideNativeSynthesis();
    }
    if (!enabled) return;
    @import("antfly_local_sources").common_stable_sort.provideNativeSorts();
    @import("antfly_local_sources").sql_scalar.provideNativeLookup();
    @import("httpx").tls.provideNativePrefix();
}
