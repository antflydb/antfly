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

struct ExpertPlane {
  termite_metal_linear_params linear;
  uint start;
  uint id;
};
kernel void single_expert(device const float *input [[buffer(0)]],
                          device const uchar *weight [[buffer(1)]],
                          device float *output [[buffer(2)]],
                          constant ExpertPlane &e [[buffer(3)]],
                          threadgroup char *scratch [[threadgroup(0)]],
                          ushort tid [[thread_index_in_threadgroup]],
                          ushort sg [[simdgroup_index_in_threadgroup]],
                          uint3 tg [[threadgroup_position_in_grid]]) {
  if ((e.linear.rows & 31u) == 0)
    termite_q4_0_matrix_aligned_impl<0>(input, weight, output, e.linear,
                                        scratch, tid, sg, tg);
  else
    termite_q4_0_matrix_aligned_impl<1>(input, weight, output, e.linear,
                                        scratch, tid, sg, tg);
}
