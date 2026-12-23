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

//! Shared ML-DSA-87 wire codec. Each caller owns the signing credential,
//! trust decision and protocol context.
const std = @import("std");
pub const MLDSA87 = std.crypto.sign.mldsa.MLDSA87;

pub fn sign(pair: *const MLDSA87.KeyPair, message: []const u8, context: []const u8) !PqSignature {
    return (try pair.signWithContext(message, null, context)).toBytes();
}

pub const PqPublicKey = [MLDSA87.PublicKey.encoded_length]u8;
pub const PqSignature = [MLDSA87.Signature.encoded_length]u8;

/// Common ML-DSA codec. The caller selects the public key from its own
/// trust policy and binds the context for the lifetime of the verifier.
pub const PqVerifier = struct {
    key: MLDSA87.PublicKey,
    context: []const u8,

    pub fn init(public: *const PqPublicKey, context: []const u8) !PqVerifier {
        return .{ .key = try MLDSA87.PublicKey.fromBytes(public.*), .context = context };
    }

    pub fn verify(self: *const PqVerifier, message: []const u8, encoded: *const PqSignature) !void {
        const signature = try MLDSA87.Signature.fromBytes(encoded.*);
        try signature.verifyWithContext(message, self.key, self.context);
    }
};

/// Verify a purpose-bound proof using an already authenticated verifier.
pub fn verify(public: *const PqPublicKey, message: []const u8, context: []const u8, encoded: *const PqSignature) !void {
    const verifier = try PqVerifier.init(public, context);
    try verifier.verify(message, encoded);
}

const base64 = std.base64.standard_no_pad;
pub const EncodedSignature = [base64.Encoder.calcSize(@sizeOf(PqSignature))]u8;

pub fn encodeSignature(signature: *const PqSignature) EncodedSignature {
    var encoded: EncodedSignature = undefined;
    _ = base64.Encoder.encode(&encoded, signature);
    return encoded;
}

pub fn decodeSignature(encoded: *const EncodedSignature) !PqSignature {
    var raw: PqSignature = undefined;
    base64.Decoder.decode(&raw, encoded) catch return error.Forbidden;
    if (!std.mem.eql(u8, encoded, &encodeSignature(&raw))) return error.Forbidden;
    return raw;
}
