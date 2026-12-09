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
const Allocator = std.mem.Allocator;
const model = @import("gliner_boundary.zig");
const policy = @import("gliner_boundary_precision.zig");

pub const family = "gliner_boundary_bundle/v1";
pub const architecture = "antfly-gliner-boundary";
pub const marker_name = "antfly_inference_bundle.json";
pub const model_name = "model.gguf";
pub const sidecar_names = [_][]const u8{ "config.json", "encoder_config/config.json", "tokenizer.json", "tokenizer_config.json" };
pub const max_receipt_bytes = 64 * 1024;

pub const FilePin = struct { path: []const u8, size_bytes: u64, sha256: []const u8 };
pub const Receipt = struct {
    family: []const u8,
    version: u32,
    architecture_version: u32,
    config_version: u32,
    tensor_policy_version: u32,
    backbone: model.Backbone,
    precision: policy.Precision,
    /// Source files are recorded independently from converted output files.
    source_files: []const FilePin,
    files: []const FilePin,
};
pub const Parsed = std.json.Parsed(Receipt);

/// Digest of bytes already consumed by a metadata parser. Keeping this small
/// value lets bundle admission verify that exact snapshot without reopening it.
pub const Digest = struct {
    size_bytes: u64,
    sha256: [64]u8,
    pub fn of(bytes: []const u8) Digest {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
        return .{ .size_bytes = bytes.len, .sha256 = std.fmt.bytesToHex(digest, .lower) };
    }
    /// Authenticate a complete existing file mapping with sequential readahead,
    /// then restore the sparse-access policy used by inference weight reads.
    pub fn ofMapped(bytes: []const u8) Digest {
        const file = @import("../util/c_file.zig");
        file.MmapRegion.adviseBytesSequential(bytes);
        defer file.MmapRegion.adviseBytesRandom(bytes);
        return of(bytes);
    }
    pub fn verify(self: Digest, expected: FilePin) !void {
        if (self.size_bytes != expected.size_bytes or !std.mem.eql(u8, &self.sha256, expected.sha256))
            return error.GlinerBoundaryArtifactMismatch;
    }
};

/// The snapshot consumed by a live session. This is independent of source
/// pathnames and remains useful when an immutable model directory is renamed.
pub const Identity = struct {
    backbone: model.Backbone,
    precision: policy.Precision,
    weight: Digest,
    sidecars: [4]Digest,

    pub fn fingerprint(self: Identity) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-gliner-boundary-inference-artifact/v1\x00");
        hash.update(@tagName(self.backbone));
        hash.update(@tagName(self.precision));
        hash.update(&self.weight.sha256);
        for (self.sidecars) |sidecar| hash.update(&sidecar.sha256);
        return hash.finalResult();
    }

    pub fn verifySidecars(self: Identity, sidecars: [4]Digest) !void {
        for (self.sidecars, sidecars) |expected, actual|
            if (expected.size_bytes != actual.size_bytes or !std.mem.eql(u8, &expected.sha256, &actual.sha256))
                return error.GlinerBoundaryArtifactMismatch;
    }
};

pub fn fileLimit(path: []const u8) !u64 {
    if (std.mem.eql(u8, path, "model.safetensors") or std.mem.eql(u8, path, model_name)) return 16 * 1024 * 1024 * 1024;
    if (std.mem.eql(u8, path, "tokenizer.json")) return 32 * 1024 * 1024;
    for (sidecar_names) |name| if (std.mem.eql(u8, path, name)) return 1024 * 1024;
    return error.InvalidGlinerBoundaryBundle;
}

fn validatePins(pins: []const FilePin, weight_name: []const u8) !void {
    if (pins.len != sidecar_names.len + 1) return error.InvalidGlinerBoundaryBundle;
    for (pins, 0..) |pin, index| {
        if (!std.mem.eql(u8, pin.path, weight_name)) {
            var found = false;
            for (sidecar_names) |name| if (std.mem.eql(u8, pin.path, name)) {
                found = true;
                break;
            };
            if (!found) return error.InvalidGlinerBoundaryBundle;
        }
        for (pins[0..index]) |prior| if (std.mem.eql(u8, prior.path, pin.path)) return error.InvalidGlinerBoundaryBundle;
        if (pin.size_bytes == 0 or pin.size_bytes > try fileLimit(pin.path) or pin.sha256.len != 64) return error.InvalidGlinerBoundaryBundle;
        for (pin.sha256) |c| if (!((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'))) return error.InvalidGlinerBoundaryBundle;
    }
}

pub fn validate(receipt: Receipt) !void {
    if (!std.mem.eql(u8, receipt.family, family) or receipt.version != 1 or
        receipt.architecture_version != model.architecture_version or receipt.config_version != model.config_version or
        receipt.tensor_policy_version != policy.policy_version) return error.UnsupportedGlinerBoundaryBundle;
    try policy.validatePrecision(receipt.backbone, receipt.precision);
    try validatePins(receipt.source_files, "model.safetensors");
    try validatePins(receipt.files, model_name);
    // Sidecars are copied verbatim. A converter cannot alter tokenization or
    // configuration while presenting itself as a precision-only conversion.
    for (sidecar_names) |name| {
        const source = try pinFor(receipt.source_files, name);
        const output = try pinFor(receipt.files, name);
        if (source.size_bytes != output.size_bytes or !std.mem.eql(u8, source.sha256, output.sha256)) return error.InvalidGlinerBoundaryBundle;
    }
}

pub fn parse(allocator: Allocator, bytes: []const u8) !Parsed {
    if (bytes.len > max_receipt_bytes) return error.GlinerBoundaryBundleLimitExceeded;
    var parsed = try std.json.parseFromSlice(Receipt, allocator, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    try validate(parsed.value);
    return parsed;
}

pub fn pinFor(pins: []const FilePin, name: []const u8) !FilePin {
    for (pins) |pin| if (std.mem.eql(u8, pin.path, name)) return pin;
    return error.InvalidGlinerBoundaryBundle;
}
