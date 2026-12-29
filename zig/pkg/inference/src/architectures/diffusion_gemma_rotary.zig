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

//! FP32 inverse frequencies registered by the pinned DiffusionGemma 26B-A4B
//! Transformers configuration on aarch64. Its contiguous vector power rounds
//! differently from scalar power. These are the active lanes before the
//! per-position sin/cos and BF16 publication.
const std = @import("std");

pub fn registeredFrequencies(theta: f32, frequency_dim: u32, active_dim: u32) ?[]const u32 {
    if (theta == 10_000 and frequency_dim == 256 and active_dim == 256) return &sliding_attention;
    if (theta == 1_000_000 and frequency_dim == 512 and active_dim == 128) return &full_attention;
    return null;
}

const sliding_attention = [_]u32{
    0x3f800000, 0x3f6e39f8, 0x3f5dafd7, 0x3f4e4bad, 0x3f3ff911, 0x3f32a506, 0x3f263de0, 0x3f1ab32b,
    0x3f0ff59a, 0x3f05f6ef, 0x3ef953cf, 0x3ee8045f, 0x3ed7e89b, 0x3ec8eb24, 0x3ebaf81b, 0x3eadfcff,
    0x3ea1e89b, 0x3e96aaea, 0x3e8c3504, 0x3e827909, 0x3e72d423, 0x3e61f835, 0x3e5247ed, 0x3e43ae7c,
    0x3e361887, 0x3e297409, 0x3e1db040, 0x3e12bd91, 0x3e088d77, 0x3dfe24e0, 0x3dec7fd6, 0x3ddc1466,
    0x3dcccccd, 0x3dbe94c6, 0x3db15978, 0x3da50956, 0x3d99940d, 0x3d8eea6b, 0x3d84fe4d, 0x3d778513,
    0x3d6655c2, 0x3d5657e4, 0x3d47763f, 0x3d399d19, 0x3d2cba15, 0x3d20bc1d, 0x3d159348, 0x3d0b30cc,
    0x3d0186e3, 0x3cf11177, 0x3ce054d2, 0x3cd0c1a8, 0x3cc2434f, 0x3cb4c691, 0x3ca8398b, 0x3c9c8b97,
    0x3c91ad39, 0x3c879008, 0x3c7c4d33, 0x3c6ac8e7, 0x3c5a7bf2, 0x3c4b50b3, 0x3c3d3311, 0x3c301052,
    0x3c23d70a, 0x3c187705, 0x3c0de12d, 0x3c040779, 0x3bf5b9b0, 0x3be4aa46, 0x3bd4ca15, 0x3bc6040f,
    0x3bb8449c, 0x3bab7983, 0x3b9f91cc, 0x3b947dae, 0x3b8a2e77, 0x3b80967d, 0x3b6f520e, 0x3b5eb47a,
    0x3b4f3e38, 0x3b40dac5, 0x3b33770f, 0x3b270153, 0x3b1b690d, 0x3b109edb, 0x3b06946f, 0x3afa78f0,
    0x3ae91528, 0x3ad8e673, 0x3ac9d75c, 0x3abbd3ed, 0x3aaec98e, 0x3aa2a6f7, 0x3a975c0e, 0x3a8cd9db,
    0x3a83126f, 0x3a73f1a3, 0x3a6301e2, 0x3a533f28, 0x3a44948c, 0x3a36ee9e, 0x3a2a3b44, 0x3a1e69a5,
    0x3a136a16, 0x3a092e02, 0x39ff4fac, 0x39ed95e2, 0x39dd1725, 0x39cdbd96, 0x39bf74d7, 0x39b229fb,
    0x39a5cb60, 0x399a489e, 0x398f9272, 0x39859aa9, 0x3978a815, 0x39676492, 0x395753e4, 0x394860c1,
    0x393a7753, 0x392d8529, 0x39217916, 0x39164324, 0x390bd472, 0x39021f2b, 0x38f22ce2, 0x38e15c91,
};
const full_attention = [_]u32{
    0x3f800000, 0x3f728cf8, 0x3f65ced3, 0x3f59bc10, 0x3f4e4bad, 0x3f437523, 0x3f39305c, 0x3f2f75b1,
    0x3f263de0, 0x3f1d8209, 0x3f153ba8, 0x3f0d6492, 0x3f05f6ef, 0x3efdda64, 0x3ef0843c, 0x3ee3e172,
    0x3ed7e89b, 0x3ecc90c7, 0x3ec1d182, 0x3eb7a2c7, 0x3eadfcff, 0x3ea4d8f8, 0x3e9c2fe1, 0x3e93fb45,
    0x3e8c3504, 0x3e84d752, 0x3e7bb964, 0x3e6e7fde, 0x3e61f835, 0x3e561912, 0x3e4ad998, 0x3e403165,
    0x3e361887, 0x3e2c8776, 0x3e23770f, 0x3e1ae090, 0x3e12bd91, 0x3e0b0801, 0x3e03ba20, 0x3df99cf8,
    0x3dec7fd6, 0x3de01313, 0x3dd44d6c, 0x3dc92617, 0x3dbe94c6, 0x3db49196, 0x3dab150f, 0x3da2181d,
    0x3d99940d, 0x3d918287, 0x3d89dd84, 0x3d829f52, 0x3d778513, 0x3d6a8417, 0x3d5e3201, 0x3d5285a1,
    0x3d47763f, 0x3d3cfb9e, 0x3d330dec, 0x3d29a5c2, 0x3d20bc1d, 0x3d184a56, 0x3d104a21, 0x3d08b588,
};

test "DiffusionGemma registered FP32 rotary buffers match the source configuration" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const cases = .{
        .{ @as(f32, 10_000), 256, 256, "cc63341a0ac42a60b986ed638fd0d45b838b72fabeffec059c463eac4ed9ea15" },
        .{ @as(f32, 1_000_000), 512, 128, "1d3c94a1b1e620518ec0f15cca2423e23410752c20f14fea36e54c71562212d9" },
    };
    inline for (cases) |case| {
        const words = registeredFrequencies(case[0], case[1], case[2]).?;
        try std.testing.expectEqual(case[2] / 2, words.len);
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        for (words) |bits| {
            var bytes: [4]u8 = undefined;
            std.mem.writeInt(u32, &bytes, bits, .little);
            digest.update(&bytes);
        }
        try std.testing.expectEqualStrings(case[3], &std.fmt.bytesToHex(digest.finalResult(), .lower));
    }
    try std.testing.expect(registeredFrequencies(20_000, 256, 256) == null);
    try std.testing.expect(registeredFrequencies(1_000_000, 512, 256) == null);
    try std.testing.expect(registeredFrequencies(1_000_000, 256, 128) == null);
}

const built_architectures = @import("built.zig");
