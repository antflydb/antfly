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

struct q4_half_block_input {
    float values[16];
    float sum;
};

inline q4_half_block_input load_q4_half_block(device const float *input) {
    q4_half_block_input tile;
    tile.sum = 0.0f;
    ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) {
        const float x0 = input[i], x1 = input[i + 1u];
        const float x16 = input[i + 16u], x17 = input[i + 17u];
        tile.sum += x0 + x1 + x16 + x17;
        tile.values[i] = x0;
        tile.values[i + 1u] = x1 / 256.0f;
        tile.values[i + 8u] = x16 / 16.0f;
        tile.values[i + 9u] = x17 / 4096.0f;
    }
    return tile;
}

inline float dot_q4_half_block(thread const q4_half_block_input &tile,
    device const uchar *block, uint lane_offset) {
    const ushort bits = (ushort(block[1]) << 8) | ushort(block[0]);
    const float scale = float(as_type<half>(bits));
    const device ushort *qs = reinterpret_cast<const device ushort *>(block + 2u) + (lane_offset >> 1);
    float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) {
        const uint packed = qs[i >> 1];
        acc[0] += tile.values[i] * float(packed & 0x000Fu);
        acc[1] += tile.values[i + 1u] * float(packed & 0x0F00u);
        acc[2] += tile.values[i + 8u] * float(packed & 0x00F0u);
        acc[3] += tile.values[i + 9u] * float(packed & 0xF000u);
    }
    return scale * (acc[0] + acc[1] + acc[2] + acc[3] - 8.0f * tile.sum);
}

template<uint ROW_BLOCKS, uint OUT_DIM, bool PerRouteInput, uint RowsPerGroup = 4u>
__attribute__((always_inline)) inline void q4_half_block_row_tile(
    device const float *input, device const uchar *weight, device float *output,
    device const uint *expert_ids, constant antfly_metal_linear_id_params &p,
    ushort lane, ushort sgitg, uint3 tg, uint groups) {
    const uint first = (tg.x * groups + sgitg) * RowsPerGroup;
    const uint route = tg.y;
    if (route >= 8u || lane >= 32u) return;
    const uint expert = expert_ids[route];
    float acc[RowsPerGroup] = {};
    if (expert >= 128u) {
        if (lane == 0u) {
            ANTFLY_FOR_UNROLL (uint row = 0; row < RowsPerGroup; ++row)
                output[route * OUT_DIM + first + row] = 0.0f;
        }
        return;
    }
    const uint half_offset = (lane % 2u) * 8u;
    const uint input_row = PerRouteInput ? route * ROW_BLOCKS * 32u : 0u;
    const uint weight_row = expert * OUT_DIM + first;
    for (uint b = lane / 2u; b < ROW_BLOCKS; b += 16u) {
        const q4_half_block_input tile = load_q4_half_block(input + input_row + b * 32u + half_offset);
        ANTFLY_FOR_UNROLL (uint row = 0; row < RowsPerGroup; ++row) {
            const uint offset = (weight_row + row) * (ROW_BLOCKS * 18u) + b * 18u;
            acc[row] += dot_q4_half_block(tile, weight + offset, half_offset);
        }
    }
    static_assert(OUT_DIM % RowsPerGroup == 0, "requires complete output-row tiles");
    ANTFLY_FOR_UNROLL (uint row = 0; row < RowsPerGroup; ++row) acc[row] = simd_sum(acc[row]);
    if (lane == 0u) {
        ANTFLY_FOR_UNROLL (uint row = 0; row < RowsPerGroup; ++row)
            output[route * OUT_DIM + first + row] = acc[row];
    }
}
