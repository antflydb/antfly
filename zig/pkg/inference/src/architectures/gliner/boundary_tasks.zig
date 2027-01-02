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

//! The GLiNER2.5 task scorers' shared limits and routes: the planned
//! boundary forward's classification, relation and record scorers
//! (`boundary_tasks_device.zig`) and the decoders that read their results.

const head = @import("boundary_head.zig");
const Span = @import("boundary_ops.zig").Span;

pub const Limits = struct {
    math: head.Limits = .{},
    max_classification_choices: usize = 4096,
    max_relation_pairs: usize = 65536,
    max_record_fields: usize = 256,
    max_candidates_per_field: usize = 4096,
    max_record_instances: usize = 4096,
};

pub const RelationPair = struct {
    batch_index: i64,
    relation_index: i64,
    head_span: head.SignedSpan,
    tail_span: head.SignedSpan,
    valid: bool = true,
};

pub const RecordMode = enum { natural, latent, anchorless };
pub const RecordSeed = struct { field: usize, candidate: usize };

pub const RecordFieldResult = struct {
    candidate_spans: []Span,
    candidate_logits: []f32,
    assign_logits: []f32, // [instances,1+Cf], ABSENT is column zero
};
