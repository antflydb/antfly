// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import { whisperPromptIds } from "../dist/runtime-assets/runtime/whisper-session.js";

const controls = {
  startOfPrev: 50361,
  suppressed: new Set([50258, 50361, 50363]),
  eos: new Set([50257]),
  timestampStart: 50364,
};

test("a Whisper prompt opens the previous-text slot and keeps only text tokens", () => {
  assert.deepEqual(whisperPromptIds(Int32Array.of(7, 8, 9), controls, 448), [50361, 7, 8, 9]);
  // Control tokens spelled out in the prompt, end of text and timestamps are dropped.
  assert.deepEqual(whisperPromptIds([7, 50258, 50257, 50364, 51000, 8], controls, 448), [50361, 7, 8]);
  assert.deepEqual(whisperPromptIds([], controls, 448), []);
  assert.deepEqual(whisperPromptIds([50257, 50363], controls, 448), []);
});

test("a long Whisper prompt keeps its last tokens within half the decoder context", () => {
  const ids = Array.from({ length: 500 }, (_, index) => index);
  const prompt = whisperPromptIds(ids, controls, 448);
  assert.equal(prompt.length, 224);
  assert.deepEqual(prompt.slice(0, 2), [50361, 277]);
  assert.equal(prompt.at(-1), 499);
  assert.equal(whisperPromptIds(ids, controls, 8).length, 4);
});

test("a checkpoint without the previous-text token rejects prompts", () => {
  assert.throws(
    () => whisperPromptIds([7], { ...controls, startOfPrev: undefined }, 448),
    /startofprev/
  );
});
