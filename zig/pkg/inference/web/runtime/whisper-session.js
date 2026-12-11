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

import { inspectBundle } from './extraction-bundle.js';
import { verifyBundlePins } from './bundle-integrity.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();
export const WHISPER_ABI_VERSION = 4;

function checkedElements(...dims) {
  const count = dims.reduce((n, dim) => n * dim, 1);
  if (dims.some(dim => !Number.isSafeInteger(dim) || dim <= 0) || count > 0xffffffff) {
    throw new RangeError('Invalid Whisper buffer dimensions');
  }
  return count;
}

function configObject(config) {
  return typeof config === 'string' ? JSON.parse(config) : config;
}

function int64(values) {
  return values instanceof BigInt64Array ? values : BigInt64Array.from(values, BigInt);
}

function withBuffers(abi, run) {
  const allocations = [];
  const alloc = (bytes, Type, values) => {
    const ptr = abi.invoke('wasm_alloc', [abi.size(bytes)]);
    allocations.push([ptr, bytes]);
    if (values) abi.writeArray(Type, ptr, values);
    return ptr;
  };
  try { return run(alloc); }
  finally {
    for (let i = allocations.length - 1; i >= 0; i--) abi.free(...allocations[i]);
  }
}

export function selectWhisperToken(logits, vocabSize, { suppressed, beginSuppressed, eos, timestampStart }, first) {
  let best = -1;
  let score = -Infinity;
  const start = logits.length - vocabSize;
  for (let id = 0; id < vocabSize; id++) {
    if (id >= timestampStart && !eos.has(id)) continue;
    const value = logits[start + id];
    if (value > score && !suppressed.has(id) && !(first && beginSuppressed.has(id))) {
      best = id;
      score = value;
    }
  }
  if (best < 0) throw new Error('Whisper decoder returned no eligible token');
  return eos.has(best) ? null : best;
}

// With a dictionary, the runtime chooses: the same code native Antfly uses. It
// expects every ineligible token at negative infinity.
function chooseBiasedToken(abi, model, request, row, logitsPtr, vocabSize, { suppressed, beginSuppressed, eos, timestampStart }, first) {
  if (row.length !== vocabSize) throw new Error('Whisper decoder returned more than one row of logits');
  for (const id of suppressed) row[id] = -Infinity;
  if (first) for (const id of beginSuppressed) row[id] = -Infinity;
  for (let id = timestampStart; id < vocabSize; id++) if (!eos.has(id)) row[id] = -Infinity;
  const token = abi.invoke('whisper_request_choose', [model, request, logitsPtr, abi.size(vocabSize)]);
  if (row[token] === -Infinity) throw new Error('Whisper decoder returned no eligible token');
  return eos.has(token) ? null : token;
}

// Bound text before trimming, encoding, or copying it to a worker.
const WHISPER_PROMPT_MAX_CHARS = 8192;

export function normalizeWhisperPrompt(prompt) {
  if (prompt === undefined) return '';
  if (typeof prompt !== 'string') throw new TypeError('prompt must be a string');
  let start = Math.max(0, prompt.length - WHISPER_PROMPT_MAX_CHARS);
  if (start > 0 && /[\uD800-\uDBFF][\uDC00-\uDFFF]/.test(prompt.slice(start - 1, start + 1))) start++;
  return prompt.slice(start).trim();
}

// OpenAI Whisper keeps at most half the decoder context, including the token
// that opens the previous-text slot. Leave room for the model prefix and one output token.
export function whisperPromptIds(ids, { prefix, startOfPrev, control, timestampStart }, maxTargetPositions) {
  if (startOfPrev === undefined) throw new Error('This Whisper checkpoint has no <|startofprev|> token; prompt is unsupported');
  if (ids.some(id => id < 0 || id >= timestampStart || control.has(id))) {
    throw new Error('prompt must not contain Whisper control tokens such as <|endoftext|>');
  }
  if (!ids.length) return [];
  const limit = Math.min(Math.floor(maxTargetPositions / 2) - 1, maxTargetPositions - prefix.length - 2);
  if (limit < 1) throw new RangeError('This Whisper checkpoint has no room for a prompt');
  return [startOfPrev, ...ids.slice(Math.max(0, ids.length - limit))];
}

// Instantiated only on the thread that owns the model and linear memory.
export class WhisperSession {
  constructor(abi) {
    this.abi = abi;
    this.configs = new Map();
  }

  async loadModel(source, config) {
    const abi = this.abi;
    if (abi.exports.whisper_abi_version?.() !== WHISPER_ABI_VERSION ||
        !['whisper_request_create', 'whisper_request_step', 'whisper_request_free', 'whisper_request_set_dictionary', 'whisper_request_choose'].every(name => typeof abi.exports[name] === 'function')) {
      throw Object.assign(new Error('Whisper WASM ABI mismatch; rebuild browser assets'), { code: 'RUNTIME_INCOMPATIBLE' });
    }
    const configBytes = encoder.encode(typeof config === 'string' ? config : JSON.stringify(config));
    const metadata = configObject(config);
    const dimensions = { d_model: metadata.d_model ?? 384, vocab_size: metadata.vocab_size ?? 51865 };
    const bytes = source instanceof Blob || source instanceof Uint8Array ? source : new Uint8Array(source);
    const size = bytes instanceof Blob ? bytes.size : bytes.byteLength;
    const ptr = abi.invoke('wasm_alloc', [abi.size(size)]);
    try {
      if (bytes instanceof Blob) {
        const chunkSize = 8 * 1024 ** 2;
        for (let at = 0; at < size; at += chunkSize) {
          const chunk = new Uint8Array(await bytes.slice(at, at + chunkSize).arrayBuffer());
          abi.copyBytesIn(abi.offset(ptr) + at, chunk);
        }
      } else {
        abi.copyBytesIn(ptr, bytes);
      }
      const handle = withBuffers(abi, alloc => abi.invoke('load_model_whisper', [
        ptr, abi.size(size), alloc(configBytes.length, Uint8Array, configBytes), abi.size(configBytes.length),
      ]));
      this.configs.set(handle, dimensions);
      return handle;
    } finally { abi.free(ptr, size); }
  }

  async load(files, precision, progress) {
    if (this.loading) throw new Error('Whisper bundle load in progress');
    if (this.bundle) throw new Error('Unload the current Whisper model first');
    this.loading = true;
    try { return await this.#loadBundle(files, precision, progress); }
    finally { this.loading = false; }
  }

  async #loadBundle(files, precision, progress) {
    const info = await inspectBundle(files, precision);
    if (info.architecture !== 'whisper') throw new Error('Expected a Whisper bundle');
    await verifyBundlePins(this.abi, info, progress);
    const tokenizer = await info.files.get('tokenizer.json').text();
    const { controls } = info;
    const abi = this.abi;
    progress?.({ stage: 'weights', file: 'model.safetensors', loaded: 0, total: info.bytes });
    const model = await this.loadModel(info.files.get('model.safetensors'), info.config);
    try {
      const bytes = encoder.encode(tokenizer);
      const tok = withBuffers(abi, alloc => abi.invoke('load_tokenizer', [alloc(bytes.length, Uint8Array, bytes), abi.size(bytes.length)]));
      this.bundle = { model, tok, controls, config: { ...info.config } };
      progress?.({ stage: 'weights', file: 'model.safetensors', loaded: info.bytes, total: info.bytes });
      // File bytes and parsed assets remain on the owning thread.
      const { files: _, controls: _controls, ...publicInfo } = info;
      return publicInfo;
    } catch (error) {
      if (!abi.invalidated) {
        if (this.bundle) abi.invoke('unload_tokenizer', [this.bundle.tok]);
        this.bundle = undefined;
        this.unloadModel(model);
      }
      throw error;
    }
  }

  unloadModel(handle) {
    if (this.bundle?.model === handle) return this.unload();
    this.configs.delete(handle);
    this.abi.invoke('unload_model', [handle]);
  }

  unload() {
    if (this.loading) throw new Error('Whisper bundle load in progress');
    if (!this.bundle) return;
    const { model, tok } = this.bundle;
    this.bundle = undefined;
    this.unloadModel(model);
    this.abi.invoke('unload_tokenizer', [tok]);
  }

  encode(model, mel, batch, frames) {
    const abi = this.abi;
    const config = this.configs.get(model);
    if (!config) throw new Error('whisper_encode: InvalidHandle');
    const count = checkedElements(batch, Math.ceil(frames / 2), config.d_model);
    return withBuffers(abi, alloc => {
      const input = alloc(mel.length * 4, Float32Array, mel);
      const output = alloc(count * 4);
      abi.invoke('whisper_encode', [model, input, abi.size(mel.length), batch, frames, output, abi.size(count)]);
      return abi.readCopy(Float32Array, output, count);
    });
  }

  decode(model, ids, hidden, mask, batch, decSeq, encSeq) {
    const abi = this.abi;
    const config = this.configs.get(model);
    if (!config) throw new Error('whisper_decode: InvalidHandle');
    const count = checkedElements(batch, decSeq, config.vocab_size);
    const tokens = int64(ids), attention = int64(mask);
    return withBuffers(abi, alloc => {
      const tokensPtr = alloc(tokens.byteLength, BigInt64Array, tokens);
      const hiddenPtr = alloc(hidden.length * 4, Float32Array, hidden);
      const maskPtr = alloc(attention.byteLength, BigInt64Array, attention);
      const output = alloc(count * 4);
      abi.invoke('whisper_decode', [model, tokensPtr, abi.size(tokens.length), hiddenPtr, abi.size(hidden.length),
        maskPtr, abi.size(attention.length), batch, decSeq, encSeq, output, abi.size(count)]);
      return abi.readCopy(Float32Array, output, count);
    });
  }

  #promptIds(prompt) {
    const { tok, controls, config } = this.bundle;
    const abi = this.abi;
    // Whisper text tokens carry their leading space; a prompt reads as text before the transcript.
    const bytes = encoder.encode(` ${prompt}`);
    return withBuffers(abi, alloc => {
      // Byte-level BPE emits at most one token per byte before merges.
      // Leave a sentinel slot to detect truncation by a checkpoint's normalizer.
      const capacity = bytes.length + 1;
      const out = alloc(capacity * 4);
      const input = alloc(bytes.length, Uint8Array, bytes);
      const count = abi.invoke('tokenize_raw', [tok, input, abi.size(bytes.length), out, capacity]);
      if (count === capacity) throw new RangeError('Whisper tokenizer expanded the prompt beyond its tokenization budget');
      return whisperPromptIds(abi.view(Int32Array, out, count), controls, config.max_target_positions);
    });
  }

  transcribe({ samples, sampleRate, channels }, maxTokens, prompt, dictionary) {
    const abi = this.abi;
    if (!this.bundle) throw new Error('Load a Whisper bundle before transcribing');
    const { model, tok, controls, config } = this.bundle;
    const start = performance.now();
    const initial = prompt ? [...this.#promptIds(prompt), ...controls.prefix] : controls.prefix;
    let dictionaryUsed = dictionary === undefined ? undefined : 0;
    const available = config.max_target_positions - initial.length;
    const budget = maxTokens === undefined ? Math.min(96, available) : maxTokens;
    if (!Number.isInteger(budget) || budget <= 0 || budget > available) {
      throw new RangeError(`max_tokens must be an integer between 1 and ${available}`);
    }
    const text = withBuffers(abi, alloc => {
      let request = 0;
      try {
        request = withBuffers(abi, temp => {
          const pcm = temp(samples.byteLength, Float32Array, samples);
          const mel = temp(abi.invoke('audio_whisper_mel_size') * 4);
          const meta = temp(8);
          const melCount = abi.invoke('audio_whisper_mel_interleaved', [pcm, abi.size(samples.length), sampleRate, channels, mel, meta]);
          const [bins, frames] = abi.view(Uint32Array, meta, 2);
          if (bins !== config.num_mel_bins || Math.ceil(frames / 2) !== config.max_source_positions) {
            throw new Error('Whisper mel dimensions do not match the checkpoint');
          }
          return abi.invoke('whisper_request_create', [model, mel, abi.size(melCount), frames]);
        });
        if (dictionary?.length) {
          const bytes = encoder.encode(JSON.stringify(dictionary));
          dictionaryUsed = withBuffers(abi, temp => abi.invoke('whisper_request_set_dictionary',
            [model, request, tok, temp(bytes.length, Uint8Array, bytes), abi.size(bytes.length)]));
        }
        const tokens = alloc(initial.length * 8, BigInt64Array, int64(initial));
        const logits = alloc(checkedElements(config.vocab_size) * 4);
        const outputIds = [];
        for (let step = 0; step < budget; step++) {
          const rows = step === 0 ? initial.length : 1;
          const written = abi.invoke('whisper_request_step', [model, request, tokens, abi.size(rows), logits, abi.size(config.vocab_size)]);
          const row = abi.view(Float32Array, logits, written);
          const token = dictionaryUsed
            ? chooseBiasedToken(abi, model, request, row, logits, config.vocab_size, controls, step === 0)
            : selectWhisperToken(row, config.vocab_size, controls, step === 0);
          if (token === null) break;
          outputIds.push(token);
          if (step + 1 < budget) abi.view(BigInt64Array, tokens, 1)[0] = BigInt(token);
        }
        if (outputIds.length === 0) return '';
        const ids = Int32Array.from(outputIds);
        const lenPtr = alloc(4);
        const ptr = abi.invoke('decode_tokens', [tok, alloc(ids.byteLength, Int32Array, ids), abi.size(ids.length), lenPtr]);
        const len = abi.view(Uint32Array, lenPtr, 1)[0];
        try { return decoder.decode(abi.view(Uint8Array, ptr, len)).trim(); }
        finally { abi.free(ptr, len); }
      } finally {
        if (request && !abi.invalidated) abi.invoke('whisper_request_free', [model, request]);
      }
    });
    const value = { text };
    if (dictionaryUsed !== undefined) value.dictionary_entries_used = dictionaryUsed;
    return { value, elapsedMs: performance.now() - start, wasmBytes: abi.exports.memory.buffer.byteLength };
  }
}
