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

//! Canonical fixed-width ML-DSA-87 encoding shared by managed owners.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

const base64 = std.base64.standard_no_pad;
pub const EncodedSignature = [base64.Encoder.calcSize(@sizeOf(signing.PqSignature))]u8;

pub fn encodeSignature(signature: *const signing.PqSignature) EncodedSignature {
    var encoded: EncodedSignature = undefined;
    _ = base64.Encoder.encode(&encoded, signature);
    return encoded;
}

pub fn verifySignature(encoded: *const EncodedSignature, public: *const signing.PqPublicKey, message: []const u8, domain: []const u8) !void {
    var signature: signing.PqSignature = undefined;
    base64.Decoder.decode(&signature, encoded) catch return error.Forbidden;
    if (!std.mem.eql(u8, encoded, &encodeSignature(&signature))) return error.Forbidden;
    signing.verifyPq(public, message, domain, &signature) catch return error.Forbidden;
}
