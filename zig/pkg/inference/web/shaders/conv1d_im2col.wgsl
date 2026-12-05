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

// Pack [batch, channels, time] or [batch, time, channels] into rows for
// the existing dense projection: [batch * out_time, channels * kernel_size].
struct Params {
    len: u32,
    channels: u32,
    time: u32,
    kernel_size: u32,
    stride: u32,
    padding: u32,
    out_time: u32,
    time_major: u32,
};
@group(0) @binding(0) var<storage, read> input: array<f32>;
@group(0) @binding(2) var<storage, read_write> output: array<f32>;
@group(0) @binding(3) var<uniform> p: Params;

@compute @workgroup_size(256)
fn conv1d_im2col(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {
    let i = gid.y * grid.x * 256u + gid.x;
    if (i >= p.len) { return; }
    let tap = i % p.kernel_size;
    let channel = (i / p.kernel_size) % p.channels;
    let row = i / (p.channels * p.kernel_size);
    let batch = row / p.out_time;
    let position = (row % p.out_time) * p.stride + tap;
    var value = 0.0;
    if (position >= p.padding && position - p.padding < p.time) {
        let time = position - p.padding;
        let source = select((batch * p.channels + channel) * p.time + time,
                            (batch * p.time + time) * p.channels + channel,
                            p.time_major != 0u);
        value = input[source];
    }
    output[i] = value;
}
