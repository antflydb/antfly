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

//! Versioned boundary bundle integrity and precision contract. A receipt is
//! an integrity record, not a quality qualification or a publisher signature.
//! The model loader verifies the bytes of its opened tensor store, so a
//! different same-size GGUF cannot be admitted using stale receipt metadata.
const std = @import("std");
const model = @import("gliner_boundary.zig");
const policy = @import("gliner_boundary_artifact.zig");
const access = @import("tensor_access.zig");
const gguf = @import("../gguf/root.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Allocator = std.mem.Allocator;

const receipt_contract = @import("gliner_boundary_receipt.zig");
pub const family = receipt_contract.family;
pub const architecture = receipt_contract.architecture;
pub const marker_name = receipt_contract.marker_name;
pub const model_name = receipt_contract.model_name;
pub const sidecar_names = receipt_contract.sidecar_names;
pub const max_receipt_bytes = receipt_contract.max_receipt_bytes;
pub const FilePin = receipt_contract.FilePin;
pub const Receipt = receipt_contract.Receipt;
pub const Parsed = receipt_contract.Parsed;
pub const Digest = receipt_contract.Digest;
pub const Identity = receipt_contract.Identity;
pub const fileLimit = receipt_contract.fileLimit;
pub const validate = receipt_contract.validate;
pub const parse = receipt_contract.parse;
pub const pinFor = receipt_contract.pinFor;

/// Use with the exact mapped bytes retained by the runtime or the bytes that
/// were passed to the tokenizer/config parser, not a separately reopened path.
pub fn verifyBytes(pin: FilePin, bytes: []const u8, control: ?Control) !void {
    if (bytes.len != pin.size_bytes or bytes.len > try fileLimit(pin.path)) return error.GlinerBoundaryArtifactMismatch;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var offset: usize = 0;
    while (offset < bytes.len) {
        if (control) |active| try active.check();
        const end = @min(bytes.len, offset +| (256 * 1024));
        hasher.update(bytes[offset..end]);
        offset = end;
    }
    if (control) |active| try active.check();
    const digest = std.fmt.bytesToHex(hasher.finalResult(), .lower);
    if (!std.mem.eql(u8, &digest, pin.sha256)) return error.GlinerBoundaryArtifactMismatch;
}

pub fn validateLoadedGguf(allocator: Allocator, receipt: Receipt, config: model.Config, file: *const gguf.format.File, bytes: []const u8, control: ?Control) !policy.Summary {
    try validate(receipt);
    if (config.backbone != receipt.backbone or config.version != receipt.config_version or config.architecture_version != receipt.architecture_version)
        return error.GlinerBoundaryArtifactMismatch;
    try verifyBytes(try pinFor(receipt.files, model_name), bytes, control);
    const meta = gguf.metadata.View.init(file);
    if (!std.mem.eql(u8, meta.getString("general.architecture") orelse "", architecture) or
        !std.mem.eql(u8, meta.getString("antfly.boundary.precision") orelse "", @tagName(receipt.precision)) or
        !std.mem.eql(u8, meta.getString("antfly.boundary.backbone") orelse "", @tagName(receipt.backbone)) or
        !std.mem.eql(u8, meta.getString("antfly.boundary.source_sha256") orelse "", (try pinFor(receipt.source_files, "model.safetensors")).sha256) or
        meta.getU64("antfly.boundary.architecture_version") != model.architecture_version or
        meta.getU64("antfly.boundary.config_version") != model.config_version or
        meta.getU64("antfly.boundary.tensor_policy_version") != policy.policy_version)
        return error.InvalidGlinerBoundaryBundle;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const descriptors = try a.alloc(access.Descriptor, file.tensors.len);
    for (file.tensors, descriptors) |tensor, *descriptor| {
        const shape = try a.alloc(i64, tensor.dimensions.len);
        for (tensor.dimensions, 0..) |dim, index| shape[shape.len - 1 - index] = std.math.cast(i64, dim) orelse return error.InvalidGlinerBoundaryTensorShape;
        descriptor.* = .{
            .name = tensor.name,
            .shape = shape,
            .encoding = .{ .gguf = tensor.tensor_type },
            .byte_len = std.math.cast(usize, gguf.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.InvalidGlinerBoundaryTensorShape) orelse return error.InvalidGlinerBoundaryTensorShape,
            .quantized = !std.meta.eql(tensor.tensor_type, gguf.tensor_types.TensorType{ .known = .F32 }) and !std.meta.eql(tensor.tensor_type, gguf.tensor_types.TensorType{ .known = .F16 }),
        };
    }
    return policy.validate(a, config.backbone, receipt.precision, descriptors, control);
}

test "gliner boundary bundle rejects missing duplicate unsafe and changed sidecars" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const zero = z17RepeatString("0", 64);
    const source = [_]FilePin{
        .{ .path = "model.safetensors", .size_bytes = 32, .sha256 = zero },
        .{ .path = "config.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "encoder_config/config.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "tokenizer.json", .size_bytes = 1, .sha256 = zero },
        .{ .path = "tokenizer_config.json", .size_bytes = 1, .sha256 = zero },
    };
    var output = source;
    output[0].path = model_name;
    const receipt = Receipt{ .family = family, .version = 1, .architecture_version = 1, .config_version = 3, .tensor_policy_version = 1, .backbone = .small, .precision = .q4_0, .source_files = &source, .files = &output };
    try validate(receipt);
    const bytes = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(bytes);
    var parsed = try parse(a, bytes);
    defer parsed.deinit();
    try std.testing.expectEqual(policy.Precision.q4_0, parsed.value.precision);
    const invalid_config = std.mem.zeroes(model.Config);
    const empty_file = std.mem.zeroes(gguf.format.File);
    try std.testing.expectError(error.GlinerBoundaryArtifactMismatch, validateLoadedGguf(a, receipt, invalid_config, &empty_file, "abc", null));
    output[4].path = "../tokenizer_config.json";
    try std.testing.expectError(error.InvalidGlinerBoundaryBundle, validate(receipt));
    output[4] = output[3];
    try std.testing.expectError(error.InvalidGlinerBoundaryBundle, validate(receipt));
    output[4] = source[4];
    output[4].sha256 = z17RepeatString("1", 64);
    try std.testing.expectError(error.InvalidGlinerBoundaryBundle, validate(receipt));
    output[4] = source[4];
    var incomplete = receipt;
    incomplete.files = output[0..4];
    try std.testing.expectError(error.InvalidGlinerBoundaryBundle, validate(incomplete));
}

test "gliner boundary bundle rehashes actual bytes and checks cancellation" {
    try built_architectures.skipUnless(.gliner);
    const pin = FilePin{ .path = model_name, .size_bytes = 3, .sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" };
    try verifyBytes(pin, "abc", null);
    try std.testing.expectError(error.GlinerBoundaryArtifactMismatch, verifyBytes(pin, "abd", null));
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, verifyBytes(pin, "abc", .{ .check_fn = Cancel.check }));
}

test "gliner boundary identity binds artifact precision and the consumed sidecar snapshots" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    _ = a;
    const config = Digest.of("config");
    const identity = Identity{ .backbone = .small, .precision = .fp32, .weight = Digest.of("weight"), .sidecars = .{ config, Digest.of("encoder"), Digest.of("tokenizer"), Digest.of("tokenizer_config") } };
    try identity.verifySidecars(identity.sidecars);
    var changed = identity;
    changed.sidecars[2] = Digest.of("Tokenizer");
    try std.testing.expectError(error.GlinerBoundaryArtifactMismatch, identity.verifySidecars(changed.sidecars));
    try std.testing.expect(!std.mem.eql(u8, &identity.fingerprint(), &changed.fingerprint()));
    changed = identity;
    changed.precision = .q8_0;
    try std.testing.expect(!std.mem.eql(u8, &identity.fingerprint(), &changed.fingerprint()));
    changed = identity;
    changed.weight = Digest.of("Weight");
    try std.testing.expect(!std.mem.eql(u8, &identity.fingerprint(), &changed.fingerprint()));
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

const built_architectures = @import("../architectures/built.zig");
