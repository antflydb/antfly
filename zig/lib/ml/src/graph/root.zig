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

pub const shape = @import("shape.zig");
pub const node = @import("node.zig");
pub const graph = @import("graph.zig");
pub const builder = @import("builder.zig");
pub const passes = @import("passes/root.zig");
pub const lower = @import("lower.zig");
pub const autodiff = @import("autodiff.zig");
pub const grad_check = @import("grad_check.zig");
pub const optimizers = @import("optimizers.zig");
pub const lora = @import("lora.zig");
pub const training = @import("training.zig");
pub const calls = @import("calls.zig");
pub const checkpoint = @import("checkpoint.zig");

pub const Shape = shape.Shape;
pub const ShapeConstraint = shape.ShapeConstraint;
pub const DType = shape.DType;
pub const ConstantCache = shape.ConstantCache;
pub const Node = node.Node;
pub const NodeId = node.NodeId;
pub const null_node = node.null_node;
pub const OpCode = node.OpCode;
pub const DebertaTrainingAttentionAttrs = node.DebertaTrainingAttentionAttrs;
pub const RangeTrainingAttentionAttrs = node.RangeTrainingAttentionAttrs;
pub const ModernBertTrainingAttentionAttrs = node.ModernBertTrainingAttentionAttrs;
pub const SegmentTrainingAttentionAttrs = node.SegmentTrainingAttentionAttrs;
pub const Graph = graph.Graph;
pub const Builder = builder.Builder;

test {
    _ = shape;
    _ = node;
    _ = graph;
    _ = builder;
    _ = passes;
    _ = lower;
    _ = autodiff;
    _ = @import("deberta_training_attention_test.zig");
    _ = @import("modernbert_training_attention_test.zig");
    _ = @import("segment_training_attention_test.zig");
    _ = grad_check;
    _ = optimizers;
    _ = lora;
    _ = checkpoint;
    _ = training;
    _ = calls;
}
