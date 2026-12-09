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

const tokenizer_mod = @import("inference_tokenizer");

pub const qwen_marks_byte_level_split_regex = tokenizer_mod.hf.qwen_marks_byte_level_split_regex;
pub const unicode_cased_byte_level_split_regex = tokenizer_mod.hf.unicode_cased_byte_level_split_regex;
pub const HfTokenizer = tokenizer_mod.hf.HfTokenizer;

test {
    _ = HfTokenizer;
}
