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

//! Final-assistant supervision shared by the native adapter trainers.
const std = @import("std");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const chat = @import("../architectures/inkling2_chat.zig");
const Message = @import("../pipelines/generation.zig").Message;
const files = @import("../util/c_file.zig");
const Allocator = std.mem.Allocator;
pub const Example = struct { inputs: []const u32, targets: []const u32 };
const JsonExample = struct { messages: []const struct { role: []const u8, content: []const u8 } };

fn prepareExample(allocator: Allocator, scratch: Allocator, tok: Tokenizer, line: []const u8, max_tokens: u32, vocab: u32) !Example {
    const parsed = try std.json.parseFromSlice(JsonExample, scratch, line, .{});
    defer parsed.deinit();
    const turns = parsed.value.messages;
    if (turns.len < 2 or !std.mem.eql(u8, turns[turns.len - 1].role, "assistant") or turns[turns.len - 1].content.len == 0)
        return error.InvalidTrainingConversation;
    const messages = try scratch.alloc(Message, turns.len - 1);
    defer scratch.free(messages);
    for (messages, turns[0 .. turns.len - 1]) |*dest, turn| dest.* = .{ .role = turn.role, .content = turn.content };
    const prompt = try chat.Prompt.init(scratch, tok, messages, .{}, false);
    defer prompt.deinit(scratch);
    const reply = try std.fmt.allocPrint(scratch, "{s}<|end_message|><|content_model_end_sampling|>", .{turns[turns.len - 1].content});
    defer scratch.free(reply);
    const completion = try tok.encode(scratch, reply);
    defer scratch.free(completion);
    if (prompt.suffix.len == 0 or completion.len == 0 or completion.len + prompt.suffix.len > max_tokens)
        return error.InvalidInkling2TrainingLength;

    const tokens = try allocator.alloc(u32, prompt.suffix.len + completion.len);
    errdefer allocator.free(tokens);
    for ([_][]const i32{ prompt.suffix, completion }, [_]usize{ 0, prompt.suffix.len }) |part, start| {
        for (part, tokens[start..][0..part.len]) |token, *dest| {
            if (token < 0 or token >= vocab) return error.InvalidInkling2Token;
            dest.* = @intCast(token);
        }
    }
    return .{ .inputs = tokens[0 .. tokens.len - 1], .targets = tokens[prompt.suffix.len..] };
}

pub fn readExamples(allocator: Allocator, scratch: Allocator, tok: Tokenizer, path: []const u8, max_tokens: u32, vocab: u32) ![]const Example {
    const text = try files.readFileMax(scratch, path, 64 * 1024 * 1024);
    defer scratch.free(text);
    var examples: std.ArrayList(Example) = .empty;
    var lines = std.mem.splitScalar(u8, text, '\n');
    var line_no: usize = 0;
    while (lines.next()) |line| {
        line_no += 1;
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (trimmed.len == 0) continue;
        const example = prepareExample(allocator, scratch, tok, trimmed, max_tokens, vocab) catch |err| {
            std.log.err("{s}:{d}: {s}", .{ path, line_no, @errorName(err) });
            return err;
        };
        try examples.append(allocator, example);
    }
    if (examples.items.len == 0) return error.EmptyTrainingDataset;
    return examples.toOwnedSlice(allocator);
}
