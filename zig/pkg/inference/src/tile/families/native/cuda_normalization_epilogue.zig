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

const program = @import("../../native_program.zig");
const tile = @import("antfly_tile");
const f = tile.fexpr;
const expr = tile.native_math.cudaExpression;
pub const source_0 = tile.native_normalization.cudaRegisterRms(.{ .width = 2560 }) ++
    "#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200\n" ++ tile.native_normalization.cudaRegisterRmsBody(.{ .width = 2816 }) ++ "#endif\n" ++ program.render(
    \\template<bool Weighted, bool Residual, bool Bf16, int ScaleStage>
    \\__device__ __forceinline__ void antfly_rms_norm_impl(
    \\    float* dst, unsigned short* dst_bf16, const float* input,
    \\    const float* weight, const float* residual, const float* scalar,
    \\    unsigned int rows, unsigned int dim, float eps)
    \\{
    \\    unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    unsigned int tid = threadIdx.x;
    \\    const unsigned int base = row * dim;
    \\    __shared__ float partial[256];
    \\    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial,
    \\        [&](unsigned i) { return input[base + i]; });
    \\    float output_scale = 1.0f;
    \\    if (ScaleStage != 0) output_scale = scalar[0];
    \\    for (unsigned int i = tid; i < dim; i += blockDim.x) {
    \\        unsigned int idx = base + i;
    \\        float value = {{scale}};
    \\        if (Weighted) value = {{weight}};
    \\        if (ScaleStage == 1) value = {{output_scale}};
    \\        if (Residual) value = {{residual}};
    \\        if (ScaleStage == 2) value = {{output_scale}};
    \\        dst[idx] = value;
    \\        if (Bf16) dst_bf16[idx] = antfly_f32_to_bf16(value);
    \\    }
    \\}
    \\
, .{
    .scale = expr(f.acc.times(.gate), "input[idx]", "", "scale", ""),
    .weight = expr(f.acc.times(.bias), "value", "weight[i]", "", ""),
    .residual = expr(f.acc.plus(.residual), "value", "", "", "residual[idx]"),
    .output_scale = expr(f.acc.times(.gate), "value", "", "output_scale", ""),
});

// Direct projection inputs share the F32 tree and affine association. Select
// the storage conversion once per export, after both multiplies.
pub const narrow = struct {
    pub const source_0 = program.join(&.{
        projectionInput(.bf16),
        projectionInput(.f16),
    });

    fn projectionInput(comptime output: enum { f16, bf16 }) []const u8 {
        const name = if (output == .f16) "antfly_rms_tree_f16" else "antfly_rms_tree_bf16";
        const convert = if (output == .f16) "__float2half_rn" else "antfly_activation_round_bf16";
        const storage = if (output == .f16) "half" else "unsigned short";
        return "extern \"C\" __global__ void " ++ name ++ "(\n    " ++ storage ++
            \\* out, const float* input, const float* raw_weight,
            \\    unsigned rows, unsigned dim, float eps, float weight_offset) {
            \\    unsigned row=blockIdx.x;if(row>=rows)return;
            \\    unsigned tid=threadIdx.x,base=row*dim;
            \\    __shared__ float partial[256];
            \\    const float scale=antfly_row_rms_tree_inverse(dim,eps,partial,[&](unsigned i){return input[base+i];});
            \\    for(unsigned i=tid;i<dim;i+=blockDim.x){
            \\        const float w=weight_offset==0.f?raw_weight[i]:__fadd_rn(raw_weight[i],weight_offset);
            \\
        ++ "        out[base+i]=" ++ convert ++ "(" ++ tile.native_math.rms(.scale_then_weight).renderNative(tile.native_math.cuda, .{ .value = "input[base+i]", .inverse = "scale", .weight = "w" }, null) ++ ");\n    }\n}\n";
    }
};

// Both head layouts publish normalized values once. The sigmoid projection
// reads the gate from the second half of each interleaved query head.
pub const heads = struct {
    const rms = tile.native_math.rms(.scale_then_weight).renderNative(tile.native_math.cuda, .{ .value = "x", .inverse = "scale", .weight = "w" }, null);
    pub const source_0 = program.render(
        \\extern "C" __global__ void antfly_head_rms_silu_f16_d128(
        \\    half* out,const float* input,const float* z,const float* weight,float eps) {
        \\    const unsigned d=threadIdx.x, i=blockIdx.x*128+d;
        \\    __shared__ float sums[4];
        \\    const float x=input[i], w=weight[d];
        \\    const float sum=antfly_row_warp_sum(x*x);
        \\    if((d&31)==0)sums[d>>5]=sum;
        \\    __syncthreads();
        \\    if(d==0)sums[0]=rsqrtf((sums[0]+sums[1]+sums[2]+sums[3])/128.f+eps);
        \\    __syncthreads();
        \\    const float scale=sums[0], gate=z[i];
        \\    out[i]=__float2half_rn(({{rms}})*({{silu}}));
        \\}
        \\extern "C" __global__ void antfly_head_sigmoid_product_f16_d256(
        \\    half* out,const float* input,const float* packed) {
        \\    const unsigned i=blockIdx.x*256+threadIdx.x;
        \\    const float gate=packed[blockIdx.x*512+256+threadIdx.x];
        \\    out[i]=__float2half_rn(input[i]*({{sigmoid}}));
        \\}
        \\extern "C" __global__ void antfly_head_rms_partial_rope_d256(
        \\    float* out,const float* input,const float* weight,const unsigned* positions,
        \\    unsigned token_count,unsigned chunks_per_token,unsigned stride,unsigned head_dim,
        \\    unsigned section_height,unsigned section_width,float theta,float eps,float offset) {
        \\    const unsigned chunk=blockIdx.x,d=threadIdx.x;
        \\    __shared__ float partial[256];
        \\    const float x=input[chunk*stride+d];
        \\    const float scale=antfly_row_rms_tree_inverse(256,eps,partial,[&](unsigned){return x;});
        \\    const float w=offset==0.f?weight[d]:__fadd_rn(weight[d],offset);
        \\    float value={{rms}};
        \\    __syncthreads();
        \\    partial[d]=value;
        \\    __syncthreads();
        \\    if(d<head_dim){
        \\    const float freq_scale=1.f;
        \\{{phase}}
        \\    float s=sinf(angle),c=cosf(angle);
        \\    float left=partial[pair],right=partial[rotary_pairs+pair];
        \\    value=d<rotary_pairs?left*c-right*s:left*s+right*c;
        \\    }
        \\    out[chunk*256+d]=value;
        \\}
        \\
    , .{
        .rms = rms,
        .silu = expr(f.acc.siluOf(), "gate", "", "", ""),
        .sigmoid = expr(tile.native_math.activation(.sigmoid, .left_associated).expr, "gate", "", "", ""),
        .phase = @import("cuda_reduce_rope.zig").mrope_phase,
    });
};
