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

//! One bounded, disposable restore-source decoder lifecycle. No DB value or
//! private store borrow escapes the owner. Staging/publication stays outside.
const FileReader = @import("backup_codec.zig").FileReader;

pub const Format = enum { native, portable };
pub const NativeLogicalInput = struct {
    store: *const FileReader,
    journal: ?*const FileReader = null,
    descriptor: ?[]const u8 = null,
    cohort_receipt: ?[]const u8 = null,
    manifest: ?*const @import("db/native_backup.zig").Manifest = null,
    repository_schema_digest: ?[32]u8 = null,
};
pub const Plan = struct {
    format: Format,
    source_path: []const u8,
    portable_reader: ?*FileReader = null,
    native_logical: ?NativeLogicalInput = null,
    expected_namespace: @import("db/doc_identity_namespace.zig").Namespace,
    owner_range: @import("byte_range.zig").ByteRange,
    cohort_seal: ?@import("db/native_backup_seal_contract.zig").Handle = null,
    cancellation: @import("antfly_cancellation").CancellationToken,
};
