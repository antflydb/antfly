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

//! `whisper transcribe --model <dir> <audio>`: Whisper transcription through
//! the architecture session (encoder and decoder on one backend). Audio of
//! any length takes the server's windowed route (`transcribeLong`): clips
//! longer than one window are cut at pauses and decoded window by window.

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const transcription = @import("../pipelines/transcription.zig");
const long_transcription = @import("../pipelines/long_transcription.zig");
const audio_mod = @import("../pipelines/audio.zig");
const whisper_prompt = @import("../pipelines/whisper_prompt.zig");
const c_file = @import("../util/c_file.zig");

pub fn transcribe(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var common = try direct.Common.parse(args.rest);
    const positional = common.positionals();
    if (positional.len != 1) {
        std.debug.print("whisper transcribe needs <audio>\n", .{});
        return error.InvalidArguments;
    }
    const audio = try c_file.readFile(allocator, positional[0]);
    defer allocator.free(audio);
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    // The server's resident preparation (the decoder's model slots on Metal).
    try model.session.prepareResident(.{ .io = io, .native_call_policy = .in_process });
    const config = session_factory.getWhisperConfig(model.session) orelse return error.InvalidModelForTranscription;
    var prompt = try whisper_prompt.PromptCache.init(allocator, args.model, model.tokenizer());
    defer prompt.deinit();
    var scratch: [3]whisper_prompt.ForcedDecoderId = undefined;
    const forced_ids = try prompt.resolve(&scratch, common.language);
    var pipeline = transcription.TranscriptionPipeline.init(allocator, model.session, model.session, model.tokenizer(), .{
        .vocab_size = config.vocab_size,
        .max_length = @intCast(config.max_target_positions),
        .decoder_start_token_id = config.decoder_start_token_id,
        .eos_token_id = config.eos_token_id,
        .n_mels = config.num_mel_bins,
        .language = common.language,
        .forced_decoder_ids = forced_ids,
        .language_tokens = prompt.language_tokens,
        .decode = prompt.decode,
        .no_timestamps_id = prompt.no_timestamps_id,
    });
    pipeline.execution_control = .{ .io = io, .native_call_policy = .in_process };
    std.debug.print("whisper: backend={s} load_ms={d:.1}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms });
    for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        var decoded = try audio_mod.decodeBounded(allocator, audio, .{}, audio_mod.default_decode_working_bytes);
        defer decoded.deinit();
        var result = try long_transcription.transcribeLong(allocator, &pipeline, decoded.samples, decoded.sample_rate, .{});
        defer result.deinit();
        const t = result.timing;
        std.debug.print("whisper: pass={d} transcribe_ms={d:.2} mel_ms={d:.2} encoder_ms={d:.2} setup_ms={d:.2} prefill_ms={d:.2} decode_ms={d:.2} steps={d} windows={d} language={s}\n", .{
            pass,
            direct.elapsedMs(io, started),
            @as(f64, @floatFromInt(t.mel_ns)) / 1e6,
            @as(f64, @floatFromInt(t.encoder_ns)) / 1e6,
            @as(f64, @floatFromInt(t.setup_ns)) / 1e6,
            @as(f64, @floatFromInt(t.prefill_ns)) / 1e6,
            @as(f64, @floatFromInt(t.decode_ns)) / 1e6,
            t.decode_steps,
            result.windows,
            result.language orelse "-",
        });
        if (pass == 0) std.debug.print("text: {s}\n", .{result.text});
    }
}
