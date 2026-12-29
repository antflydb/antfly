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

//! Re-export of lib/tile quant_dispatch.zig: the packed quant dispatch model
//! (formats, row buckets, dispatch kinds, operator support and plans).
const dispatch = @import("antfly_tile").quant_dispatch;
pub const DispatchKind = dispatch.DispatchKind;
pub const Primitive = dispatch.Primitive;
pub const Operator = dispatch.Operator;
pub const RowBucket = dispatch.RowBucket;
pub const GeneratedQuantFormatIndex = dispatch.GeneratedQuantFormatIndex;
pub const GeneratedQuantEpilogueIndex = dispatch.GeneratedQuantEpilogueIndex;
pub const generated_quant_format_count = dispatch.generated_quant_format_count;
pub const generated_quant_epilogue_count = dispatch.generated_quant_epilogue_count;
pub const GeneratedQuantDispatchCounts = dispatch.GeneratedQuantDispatchCounts;
pub const generated_quant_dispatch_counts_zero = dispatch.generated_quant_dispatch_counts_zero;
pub const generatedQuantDispatchCount = dispatch.generatedQuantDispatchCount;
pub const GeneratedQuantCounterName = dispatch.GeneratedQuantCounterName;
pub const generated_quant_counter_names = dispatch.generated_quant_counter_names;
pub const Format = dispatch.Format;
pub const PackedFormatDescriptor = dispatch.PackedFormatDescriptor;
pub const OperatorSupport = dispatch.OperatorSupport;
pub const Shape = dispatch.Shape;
pub const Plan = dispatch.Plan;
pub const plan = dispatch.plan;
pub const q8_0 = dispatch.q8_0;
pub const select = dispatch.select;
pub const primitiveForDispatch = dispatch.primitiveForDispatch;
pub const operatorForDispatch = dispatch.operatorForDispatch;
pub const packedFormatDescriptor = dispatch.packedFormatDescriptor;
pub const operatorSupport = dispatch.operatorSupport;
pub const RowOpKind = dispatch.RowOpKind;
pub const RowOpPlan = dispatch.RowOpPlan;
pub const rowOpPlan = dispatch.rowOpPlan;
pub const CopyOpKind = dispatch.CopyOpKind;
pub const CopyOpPlan = dispatch.CopyOpPlan;
pub const copyOpPlan = dispatch.copyOpPlan;
pub const AttentionKvFormat = dispatch.AttentionKvFormat;
pub const AttentionStorage = dispatch.AttentionStorage;
pub const AttentionPlan = dispatch.AttentionPlan;
pub const attentionPlan = dispatch.attentionPlan;
pub const attentionPlanWithStorage = dispatch.attentionPlanWithStorage;
pub const rowBucket = dispatch.rowBucket;
