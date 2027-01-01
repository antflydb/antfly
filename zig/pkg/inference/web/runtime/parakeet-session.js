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

// Parakeet (FastConformer CTC/TDT) speech recognition in the browser and Node.
//
// Weights stream one tensor at a time from `model.safetensors` (F32) or a
// `model.<FORMAT>.gguf` variant (F16, Q8_0, Q4_0, Q4_K) through a byte-range
// reader, so WASM memory holds the model plus a single staging tensor.
//
// A reader is `{ size, read(offset, length) -> Promise<Uint8Array> }`.
// `blobReader(blob)` adapts a File/Blob; Node callers can wrap a file handle.

import { inspectBundle } from './extraction-bundle.js';
import { verifyBundlePins } from './bundle-integrity.js';

export const PARAKEET_ABI_VERSION = 2;

const SAFETENSORS_TYPES = { F32: 0, F16: 1, BF16: 30 };
const GGUF_BLOCK = {
  0: [1, 4], 1: [1, 2], 30: [1, 2], // F32, F16, BF16
  2: [32, 18], 8: [32, 34], 12: [256, 144], // Q4_0, Q8_0, Q4_K
};
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();
const MAX_HEADER_BYTES = 100 * 1024 * 1024;

async function readRange(reader, offset, length, label) {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) ||
      offset < 0 || length < 0 || length > reader.size - offset) {
    throw new Error(`Invalid byte range for ${label}`);
  }
  const data = await reader.read(offset, length);
  if (data.length !== length) throw new Error(`Short read for ${label}`);
  return data;
}

function checkShape(shape) {
  if (!Array.isArray(shape) || shape.length === 0 || shape.length > 4 ||
      shape.some(dim => !Number.isSafeInteger(dim) || dim <= 0)) {
    throw new Error('Invalid Parakeet tensor shape');
  }
  const count = shape.reduce((a, b) => a * b, 1);
  if (!Number.isSafeInteger(count)) throw new Error('Parakeet tensor is too large');
  return count;
}

export function blobReader(blob) {
  return {
    size: blob.size,
    async read(offset, length) {
      return new Uint8Array(await blob.slice(offset, offset + length).arrayBuffer());
    },
  };
}

export async function safetensorsTensors(reader) {
  const head = await readRange(reader, 0, 8, 'safetensors signature');
  const headerLen = Number(new DataView(head.buffer, head.byteOffset, 8).getBigUint64(0, true));
  if (headerLen <= 0 || headerLen > MAX_HEADER_BYTES) throw new Error('Invalid safetensors header');
  const header = JSON.parse(textDecoder.decode(await readRange(reader, 8, headerLen, 'safetensors header')));
  const base = 8 + headerLen;
  const tensors = [];
  for (const [name, meta] of Object.entries(header)) {
    if (name === '__metadata__' || name.endsWith('num_batches_tracked')) continue;
    const type = SAFETENSORS_TYPES[meta.dtype];
    if (!Object.hasOwn(SAFETENSORS_TYPES, meta.dtype)) throw new Error(`Unsupported safetensors dtype ${meta.dtype} for ${name}`);
    const [start, end] = meta.data_offsets;
    const length = checkShape(meta.shape) * GGUF_BLOCK[type][1];
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) ||
        start < 0 || end > reader.size - base || end - start !== length) {
      throw new Error(`Invalid safetensors data offsets for ${name}`);
    }
    tensors.push({ name, shape: meta.shape, type, offset: base + start, length: end - start });
  }
  return tensors;
}

export async function ggufTensors(reader) {
  // Read a generous prefix; grow it if the header is larger.
  let prefixLen = Math.min(reader.size, 4 * 1024 * 1024);
  const limit = Math.min(reader.size, MAX_HEADER_BYTES);
  for (;;) {
    const bytes = await readRange(reader, 0, prefixLen, 'GGUF header');
    try {
      return parseGgufHeader(bytes, reader.size);
    } catch (error) {
      if (!(error instanceof RangeError)) throw error;
      if (prefixLen >= limit) throw new Error('GGUF header is truncated or too large', { cause: error });
      prefixLen = Math.min(limit, prefixLen * 4);
    }
  }
}

function parseGgufHeader(bytes, size) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let pos = 0;
  const u32 = () => { const v = view.getUint32(pos, true); pos += 4; return v; };
  const u64 = () => {
    const value = Number(view.getBigUint64(pos, true));
    pos += 8;
    if (!Number.isSafeInteger(value)) throw new Error('Unsupported GGUF integer');
    return value;
  };
  const str = () => {
    const len = u64();
    if (pos + len > bytes.length) throw new RangeError('truncated');
    const s = textDecoder.decode(bytes.subarray(pos, pos + len));
    pos += len;
    return s;
  };
  const scalarSize = { 0: 1, 1: 1, 2: 2, 3: 2, 4: 4, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8 };
  const skipScalar = (type, count) => {
    const width = scalarSize[type];
    if (width === undefined) throw new Error(`Unknown GGUF metadata type ${type}`);
    if (count > Math.floor((bytes.length - pos) / width)) throw new RangeError('truncated');
    pos += count * width;
  };
  const skipValue = (type) => {
    if (type === 8) { str(); return; }
    if (type === 9) {
      const inner = u32();
      const count = u64();
      if (inner === 8) for (let i = 0; i < count; i++) str();
      else skipScalar(inner, count);
      return;
    }
    skipScalar(type, 1);
  };
  if (textDecoder.decode(bytes.subarray(0, 4)) !== 'GGUF') throw new Error('Not a GGUF file');
  pos = 4;
  const version = u32();
  if (version !== 2 && version !== 3) throw new Error(`Unsupported GGUF version ${version}`);
  const tensorCount = u64();
  const metadataCount = u64();
  let alignment = 32;
  // Scalar metadata (strings, numbers, booleans); arrays are skipped.
  const metadata = {};
  const scalar = {
    0: () => view.getUint8(pos), 1: () => view.getInt8(pos), 2: () => view.getUint16(pos, true), 3: () => view.getInt16(pos, true),
    4: () => view.getUint32(pos, true), 5: () => view.getInt32(pos, true), 6: () => view.getFloat32(pos, true), 7: () => view.getUint8(pos) !== 0,
    12: () => view.getFloat64(pos, true),
  };
  for (let i = 0; i < metadataCount; i++) {
    const key = str();
    const type = u32();
    if (key === 'general.alignment' && type === 4) {
      alignment = u32();
      if (alignment === 0 || (alignment & (alignment - 1)) !== 0) throw new Error('Invalid GGUF alignment');
      metadata[key] = alignment;
      continue;
    }
    if (type === 8) { metadata[key] = str(); continue; }
    if (scalar[type]) {
      if (pos + scalarSize[type] > bytes.length) throw new RangeError('truncated');
      metadata[key] = scalar[type]();
    }
    skipValue(type);
  }
  const infos = [];
  for (let i = 0; i < tensorCount; i++) {
    const name = str();
    const rank = u32();
    if (rank < 1 || rank > 4) throw new Error(`Unsupported GGUF rank ${rank} for ${name}`);
    const dims = [];
    for (let d = 0; d < rank; d++) dims.push(u64());
    const type = u32();
    const offset = u64();
    infos.push({ name, dims, type, offset });
  }
  if (pos > bytes.length) throw new RangeError('truncated');
  const dataStart = Math.ceil(pos / alignment) * alignment;
  const tensors = infos.map(({ name, dims, type, offset }) => {
    const block = GGUF_BLOCK[type];
    if (!block) throw new Error(`Unsupported GGUF tensor type ${type} for ${name}`);
    const count = checkShape(dims);
    if (dims[0] % block[0] !== 0) throw new Error(`Invalid GGUF block alignment for ${name}`);
    const length = (count / block[0]) * block[1];
    if (offset % alignment !== 0 || offset > size - dataStart || length > size - dataStart - offset) {
      throw new Error(`Invalid GGUF tensor data offset for ${name}`);
    }
    return { name, shape: [...dims].reverse(), type, offset: dataStart + offset, length };
  });
  tensors.metadata = metadata;
  return tensors;
}

async function readJson(source) {
  if (source == null) return new Uint8Array();
  if (source instanceof Uint8Array) return source;
  if (typeof source === 'string') return textEncoder.encode(source);
  return textEncoder.encode(JSON.stringify(source));
}

/**
 * Load a Parakeet model into a WASM instance.
 * @param {object} options
 * @param {object} options.abi  createWasmAbi() result
 * @param {object|string|Uint8Array} options.config  config.json
 * @param {object|string|Uint8Array} [options.processor]  preprocessor_config.json or processor_config.json
 * @param {object|string|Uint8Array} options.tokenizer  tokenizer.json
 * @param {object} options.weights  byte-range reader over model.safetensors or model.<FORMAT>.gguf
 * @param {(progress: {loaded: number, total: number, tensors: number}) => void} [options.onProgress]
 */
export async function loadParakeet({ abi, config, processor, tokenizer, weights, onProgress, signal }) {
  if (!Number.isSafeInteger(weights.size) || weights.size < 4) throw new Error('Invalid Parakeet weights size');
  signal?.throwIfAborted?.();
  const head = await readRange(weights, 0, 4, 'weight signature');
  const isGguf = textDecoder.decode(head) === 'GGUF';
  const tensors = isGguf ? await ggufTensors(weights) : await safetensorsTensors(weights);
  const total = tensors.reduce((sum, t) => sum + t.length, 0);

  const scratch = [];
  const put = (bytes) => {
    const ptr = abi.alloc(Math.max(1, bytes.length));
    if (!ptr) throw abi.error(`WASM alloc failed for ${bytes.length} bytes`);
    scratch.push([ptr, Math.max(1, bytes.length)]);
    abi.copyBytesIn(ptr, bytes);
    return ptr;
  };
  const releaseScratch = () => { while (scratch.length) abi.free(...scratch.pop()); };

  let handle = 0;
  try {
    const [c, p, t] = await Promise.all([readJson(config), readJson(processor), readJson(tokenizer)]);
    handle = abi.invoke('parakeet_create', [put(c), abi.size(c.length), put(p), abi.size(p.length), put(t), abi.size(t.length)]);
    releaseScratch();
    let loaded = 0;
    let count = 0;
    for (const tensor of tensors) {
      signal?.throwIfAborted?.();
      const data = await readRange(weights, tensor.offset, tensor.length, tensor.name);
      signal?.throwIfAborted?.();
      const name = textEncoder.encode(tensor.name);
      const shape = new BigInt64Array(tensor.shape.map(BigInt));
      const namePtr = put(name);
      const shapePtr = put(new Uint8Array(shape.buffer));
      const dataPtr = put(data);
      abi.invoke('parakeet_register_tensor', [handle, namePtr, abi.size(name.length), shapePtr, shape.length, tensor.type, dataPtr, abi.size(data.length)]);
      releaseScratch();
      loaded += tensor.length;
      count += 1;
      onProgress?.({ loaded, total, tensors: count });
    }
    signal?.throwIfAborted?.();
    abi.invoke('parakeet_finalize', [handle]);
  } catch (error) {
    releaseScratch();
    if (handle && !abi.invalidated) abi.exports.parakeet_unload(handle);
    throw error;
  }
  return { handle, format: isGguf ? 'gguf' : 'safetensors', weightBytes: total, tensorCount: tensors.length };
}

// The module has no host clock; time calls on the JavaScript side.
const STAT_NAMES = ['encoderFrames', 'tokens', 'audioSeconds', 'dictionaryEntriesUsed'];

/** Transcribe mono Float32 PCM. `dictionary` is an optional array of names to
 * prefer in this request only (TDT checkpoints). Returns `{ text, stats }`;
 * `stats.dictionaryEntriesUsed` counts the entries the decoder could use. */
export function transcribeParakeet(abi, model, pcm, sampleRate, dictionary) {
  if (!Number.isInteger(sampleRate) || sampleRate <= 0 || sampleRate > 0xffffffff) {
    throw new RangeError('Invalid PCM sample rate');
  }
  if (dictionary !== undefined && (!Array.isArray(dictionary) || dictionary.some(entry => typeof entry !== 'string'))) {
    throw new TypeError('dictionary must be an array of strings');
  }
  // A zero length means no dictionary; the pointer stays a valid allocation.
  const dictionaryBytes = dictionary?.length ? textEncoder.encode(JSON.stringify(dictionary)) : new Uint8Array(0);
  const dictionaryCapacity = Math.max(1, dictionaryBytes.length);
  const pcmBytes = Math.max(4, pcm.length * 4);
  const Ptr = abi.memoryModel === 'wasm64' ? BigUint64Array : Uint32Array;
  const ptrBytes = Ptr.BYTES_PER_ELEMENT;
  const statsBytes = 8 * STAT_NAMES.length;
  const alloc = (size) => {
    const ptr = abi.alloc(size);
    if (!ptr) throw abi.error(`WASM alloc failed for ${size} bytes`);
    return ptr;
  };
  let pcmPtr, resultPtr, textPtr, statsPtr, dictionaryPtr;
  let written = 0;
  const start = performance.now();
  try {
    pcmPtr = alloc(pcmBytes);
    resultPtr = alloc(ptrBytes);
    statsPtr = alloc(statsBytes);
    abi.writeArray(Float32Array, pcmPtr, pcm);
    dictionaryPtr = alloc(dictionaryCapacity);
    abi.writeArray(Uint8Array, dictionaryPtr, dictionaryBytes);
    written = abi.offset(abi.invoke('parakeet_transcribe_alloc', [
      model.handle, pcmPtr, abi.size(pcm.length), sampleRate,
      dictionaryPtr, abi.size(dictionaryBytes.length), resultPtr,
    ]));
    [textPtr] = abi.readCopy(Ptr, resultPtr, 1);
    const text = textDecoder.decode(abi.readCopy(Uint8Array, textPtr, written));
    abi.invoke('parakeet_last_stats', [model.handle, statsPtr, abi.size(STAT_NAMES.length)]);
    const values = abi.readCopy(Float64Array, statsPtr, STAT_NAMES.length);
    const stats = Object.fromEntries(STAT_NAMES.map((name, i) => [name, values[i]]));
    stats.elapsedMs = performance.now() - start;
    return { text, stats };
  } finally {
    abi.free(statsPtr, statsBytes);
    abi.free(textPtr, written);
    abi.free(resultPtr, ptrBytes);
    abi.free(pcmPtr, pcmBytes);
    abi.free(dictionaryPtr, dictionaryCapacity);
  }
}

export function unloadParakeet(abi, model) {
  if (model?.handle) abi.exports.parakeet_unload(model.handle);
}

export function validateParakeetRequest({ prompt, max_tokens, dictionary }) {
  if (prompt !== undefined) throw new TypeError('Parakeet does not support prompt; use dictionary for names and terms');
  if (max_tokens !== undefined) throw new TypeError('Parakeet does not support max_tokens');
  if (dictionary !== undefined && (!Array.isArray(dictionary) || dictionary.some(entry => typeof entry !== 'string')))
    throw new TypeError('dictionary must be an array of strings');
}

// Owns one streamed model. Decoding and dictionary biasing stay in the shared
// native/WASM implementation; only audio downmixing and request lifetime live here.
export class ParakeetSession {
  constructor(abi) {
    this.abi = abi;
  }

  /** Loading again replaces the current model; it is released first so both
   * never share wasm32 memory. Concurrent loads are rejected. */
  /** The encoder always runs through plan execution; `options.plans` sets the
   * module's switch for its other models. */
  async load(files, precision, progress, options = {}) {
    if (this.loading) throw new Error('Parakeet bundle load in progress');
    this.loading = true;
    try {
      const abi = this.abi;
      if (abi.exports.parakeet_abi_version?.() !== PARAKEET_ABI_VERSION ||
          !['parakeet_create', 'parakeet_register_tensor', 'parakeet_finalize',
            'parakeet_transcribe_alloc', 'parakeet_last_stats', 'parakeet_unload'].every(name => typeof abi.exports[name] === 'function'))
        throw Object.assign(new Error('Parakeet WASM ABI mismatch; rebuild browser assets'), { code: 'RUNTIME_INCOMPATIBLE' });
      this.#release();
      const info = await inspectBundle(files, precision);
      if (info.architecture !== 'parakeet') throw new Error('Expected a Parakeet bundle');
      await verifyBundlePins(abi, info, progress);
      const file = info.weights[0];
      const tokenizer = await info.files.get('tokenizer.json').text();
      // Plans apply to models finalized after the switch.
      abi.exports.inference_set_plans?.(options.plans !== false ? 1 : 0);
      progress?.({ stage: 'weights', file, loaded: 0, total: info.bytes });
      const model = await loadParakeet({
        abi, config: info.config, processor: info.processor, tokenizer, weights: blobReader(info.files.get(file)),
        onProgress: p => progress?.({ stage: 'weights', file, loaded: p.loaded, total: p.total }),
      });
      try {
        progress?.({ stage: 'weights', file, loaded: info.bytes, total: info.bytes });
        this.bundle = { model, config: info.config };
        const { files: _, processor: _processor, ...publicInfo } = info;
        return { ...publicInfo, format: model.format, weightBytes: model.weightBytes, tensorCount: model.tensorCount };
      } catch (error) {
        if (!abi.invalidated) unloadParakeet(abi, model);
        throw error;
      }
    } finally {
      this.loading = false;
    }
  }

  /** Encoder plan statistics, or null when it runs eagerly. */
  planStats() {
    const abi = this.abi;
    const model = this.bundle?.model;
    if (!model || !abi.exports.parakeet_plan_stats) return null;
    const out = abi.alloc(5 * 8);
    if (!out) throw abi.error('WASM alloc failed');
    try {
      if (!abi.exports.parakeet_plan_stats(model.handle, out)) return null;
      const [forwards, guidedForwards, segments, nodes, divergences] = Array.from(abi.view(Float64Array, out, 5));
      return { forwards, guidedForwards, segments, nodes, divergences };
    } finally {
      abi.free(out, 5 * 8);
    }
  }

  unload() {
    if (this.loading) throw new Error('Parakeet bundle load in progress');
    this.#release();
  }

  #release() {
    if (!this.bundle) return;
    const { model } = this.bundle;
    this.bundle = undefined;
    unloadParakeet(this.abi, model);
  }

  transcribe({ samples, sampleRate, channels }, max_tokens, prompt, dictionary, maxDuration = 30) {
    validateParakeetRequest({ max_tokens, prompt, dictionary });
    if (!this.bundle) throw new Error('Load a Parakeet bundle before transcribing');
    if (!(samples instanceof Float32Array) || !Number.isInteger(channels) || channels <= 0 || samples.length % channels ||
        !Number.isInteger(sampleRate) || sampleRate <= 0)
      throw new TypeError('Parakeet requires interleaved Float32 PCM with valid channels and sample rate');
    if (!samples.length) throw new Error('Decoded audio clip is empty');
    if (samples.length / channels / sampleRate > maxDuration) throw new Error(`Audio clip exceeds ${maxDuration} seconds; split it before transcribing`);
    const { model, config } = this.bundle;
    if (dictionary?.length && config.model_type !== 'parakeet_tdt')
      throw new Error('Parakeet dictionary biasing requires a TDT model');
    const abi = this.abi, start = performance.now();
    let pcm = samples;
    if (channels !== 1) {
      pcm = new Float32Array(samples.length / channels);
      for (let frame = 0; frame < pcm.length; frame++) {
        let sum = 0;
        for (let channel = 0; channel < channels; channel++) sum += samples[frame * channels + channel];
        pcm[frame] = sum / channels;
      }
    }
    const { text, stats } = transcribeParakeet(abi, model, pcm, sampleRate, dictionary);
    const { dictionaryEntriesUsed, ...timing } = stats;
    return {
      value: { text, dictionary_entries_used: dictionaryEntriesUsed },
      stats: timing, elapsedMs: performance.now() - start, wasmBytes: abi.exports.memory.buffer.byteLength,
    };
  }
}
