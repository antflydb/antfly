// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// F32 NCHW grouped cross-correlation. Weights are
// [out_channels, in_channels/groups, kernel_h, kernel_w], optional bias [OC].
// Dense/grouped/pointwise: 16x16 implicit-GEMM tile, no im2col allocation.
// Dispatch (ceil(out_h*out_w/16), ceil((out_channels/groups)/16), batch*groups).
// Multiplier-one depthwise: one invocation per contiguous output element.
struct Params {
    batch: u32,
    in_channels: u32,
    out_channels: u32,
    height: u32,
    width: u32,
    kernel_h: u32,
    kernel_w: u32,
    stride_h: u32,
    stride_w: u32,
    pad_h: u32,
    pad_w: u32,
    groups: u32,
    out_h: u32,
    out_w: u32,
    has_bias: u32,
    padding: u32,
};
@group(0) @binding(0) var<storage, read> input: array<f32>;
@group(0) @binding(1) var<storage, read> weight: array<f32>;
@group(0) @binding(2) var<storage, read> bias: array<f32>;
@group(0) @binding(3) var<storage, read_write> output: array<f32>;
@group(0) @binding(4) var<uniform> p: Params;

var<workgroup> tile_weight: array<f32, 256>;
var<workgroup> tile_input: array<f32, 256>;

fn input_at(batch: u32, channel: u32, position: u32, tap: u32) -> f32 {
    let y = (position / p.out_w) * p.stride_h + tap / p.kernel_w;
    let x = (position % p.out_w) * p.stride_w + tap % p.kernel_w;
    if (y >= p.pad_h && y - p.pad_h < p.height && x >= p.pad_w && x - p.pad_w < p.width) {
        return input[((batch * p.in_channels + channel) * p.height + y - p.pad_h) * p.width + x - p.pad_w];
    }
    return 0.0;
}

@compute @workgroup_size(16, 16)
fn conv2d_nchw_tiled_f32(
    @builtin(workgroup_id) group: vec3<u32>,
    @builtin(local_invocation_id) local: vec3<u32>,
) {
    let in_group = p.in_channels / p.groups;
    let out_group = p.out_channels / p.groups;
    let batch = group.z / p.groups;
    let channel_group = group.z % p.groups;
    let oc_local = group.y * 16u + local.y;
    let oc = channel_group * out_group + oc_local;
    let position = group.x * 16u + local.x;
    let spatial = p.out_h * p.out_w;
    let kernel_area = p.kernel_h * p.kernel_w;
    let reduction_size = in_group * kernel_area;
    let index = local.y * 16u + local.x;
    var sum = 0.0;
    for (var start = 0u; start < reduction_size; start += 16u) {
        let weight_k = start + local.x;
        var w = 0.0;
        if (oc_local < out_group && weight_k < reduction_size) {
            w = weight[oc * reduction_size + weight_k];
        }
        tile_weight[index] = w;
        let input_k = start + local.y;
        var x = 0.0;
        if (position < spatial && input_k < reduction_size) {
            let ic = channel_group * in_group + input_k / kernel_area;
            x = input_at(batch, ic, position, input_k % kernel_area);
        }
        tile_input[index] = x;
        workgroupBarrier();
        for (var k = 0u; k < 16u; k++) {
            sum += tile_weight[local.y * 16u + k] * tile_input[k * 16u + local.x];
        }
        workgroupBarrier();
    }
    if (oc_local < out_group && position < spatial) {
        if (p.has_bias != 0u) { sum += bias[oc]; }
        output[(batch * p.out_channels + oc) * spatial + position] = sum;
    }
}

@compute @workgroup_size(256)
fn conv2d_nchw_depthwise_f32(
    @builtin(global_invocation_id) gid: vec3<u32>,
    @builtin(num_workgroups) grid: vec3<u32>,
) {
    let i = gid.y * grid.x * 256u + gid.x;
    let spatial = p.out_h * p.out_w;
    if (i >= p.batch * p.out_channels * spatial) { return; }
    let channel = (i / spatial) % p.out_channels;
    let batch = i / (spatial * p.out_channels);
    let position = i % spatial;
    let kernel_area = p.kernel_h * p.kernel_w;
    var sum = 0.0;
    for (var tap = 0u; tap < kernel_area; tap++) {
        sum += input_at(batch, channel, position, tap) * weight[channel * kernel_area + tap];
    }
    if (p.has_bias != 0u) { sum += bias[channel]; }
    output[i] = sum;
}
