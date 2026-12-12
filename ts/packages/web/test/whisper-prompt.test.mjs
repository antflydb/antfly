// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  normalizeWhisperPrompt,
  whisperPromptIds,
} from "../dist/runtime-assets/runtime/whisper-session.js";

// As in openai/whisper-base.en: suppress_tokens lists ordinary punctuation
// ("#" is 2, "/" is 14, ":" is 25) beside the control tokens.
const controls = {
  prefix: [50257, 50362],
  startOfPrev: 50361,
  suppressed: new Set([2, 14, 25, 50257, 50361, 50362]),
  control: new Set([50256, 50257, 50361, 50362]),
  timestampStart: 50363,
};

test("a Whisper prompt opens the previous-text slot and keeps its text, punctuation included", () => {
  assert.deepEqual(
    whisperPromptIds(Int32Array.of(7, 25, 2, 14, 9), controls, 448),
    [50361, 7, 25, 2, 14, 9]
  );
  assert.deepEqual(whisperPromptIds([7, 8], controls, 448), [50361, 7, 8]);
  assert.deepEqual(whisperPromptIds([], controls, 448), []);
});

test("control tokens spelled out in a Whisper prompt are rejected, not dropped", () => {
  for (const id of [50256, 50257, 50361, 50362, 50363, 51000])
    assert.throws(() => whisperPromptIds([7, id, 8], controls, 448), /control tokens/);
  // Control tokens are rejected anywhere in the text which was tokenized.
  const long = [50257, ...Array.from({ length: 223 }, () => 7)];
  assert.throws(() => whisperPromptIds(long, controls, 448), /control tokens/);
});

test("a long Whisper prompt keeps its last tokens within half the decoder context", () => {
  const ids = Array.from({ length: 500 }, (_, index) => index);
  const prompt = whisperPromptIds(ids, controls, 448);
  assert.equal(prompt.length, 224);
  assert.deepEqual(prompt.slice(0, 2), [50361, 277]);
  assert.equal(prompt.at(-1), 499);
  assert.equal(whisperPromptIds(ids, controls, 8).length, 4);
  assert.deepEqual(
    whisperPromptIds(ids, { ...controls, prefix: [1, 2, 3, 4, 5] }, 8),
    [50361, 499]
  );
  assert.throws(
    () => whisperPromptIds(ids, { ...controls, prefix: [1, 2, 3, 4, 5, 6] }, 8),
    /no room/
  );
});

test("a checkpoint without the previous-text token rejects prompts", () => {
  assert.throws(
    () => whisperPromptIds([7], { ...controls, startOfPrev: undefined }, 448),
    /startofprev/
  );
});

test("prompt text is bounded before trimming and preserves UTF-16 pairs", () => {
  assert.equal(normalizeWhisperPrompt(undefined), "");
  assert.equal(normalizeWhisperPrompt("  fox  "), "fox");
  assert.equal(normalizeWhisperPrompt(`fox${" ".repeat(8192)}`), "");
  const tail = "x".repeat(8191);
  assert.equal(normalizeWhisperPrompt(`prefix🐶${tail}`), tail);
  assert.equal(normalizeWhisperPrompt(`prefix🐶${tail.slice(1)}`), `🐶${tail.slice(1)}`);
  assert.throws(() => normalizeWhisperPrompt(null), /must be a string/);
});
