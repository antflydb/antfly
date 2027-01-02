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

// Speaker diarization (NVIDIA Nemotron 3 Diarization) in the browser and Node.
//
// Weights stream one tensor at a time from `model.safetensors` or NVIDIA's
// GGUF export (`Nemotron-3-Diarization.q8_0.gguf`, Q8_0 linears), so WASM
// memory holds the model plus one staging tensor. The module runs on WebGPU
// when the host provides the `webgpu` imports and WASM SIMD otherwise.
//
// Results are region timelines: `{ regions: [{ start_ms, end_ms, speakers:
// ["SPEAKER_00", ...] }], covered_ms, speakers_saturated }`. Silence has no
// region; overlapping speech lists several speakers.

import { ggufTensors, safetensorsTensors } from './parakeet-session.js';

export { blobReader } from './parakeet-session.js';

export const PROFILES = Object.freeze({ offline: 0, low_latency: 1, very_low_latency: 2, ultra_low_latency: 3 });

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

async function bytesOf(source) {
  if (source == null) return new Uint8Array();
  if (source instanceof Uint8Array) return source;
  if (typeof source === 'string') return textEncoder.encode(source);
  if (typeof source.arrayBuffer === 'function') return new Uint8Array(await source.arrayBuffer());
  return textEncoder.encode(JSON.stringify(source));
}

function profileId(profile = 'offline') {
  const id = PROFILES[profile];
  if (!Number.isInteger(id)) throw new RangeError(`Unknown diarization profile ${profile}`);
  return id;
}

function speakerLimit(maxSpeakers = 8) {
  if (!Number.isInteger(maxSpeakers) || maxSpeakers < 1 || maxSpeakers > 8) {
    throw new RangeError('maxSpeakers must be an integer from 1 to 8');
  }
  return maxSpeakers;
}

/**
 * Load a diarization model into a WASM instance.
 * @param {object} options
 * @param {object} options.abi  createWasmAbi() result
 * @param {object|string|Uint8Array|Blob} [options.config]  config.json; NVIDIA's Sortformer GGUF carries
 *   its configuration and needs none
 * @param {object|string|Uint8Array|Blob} [options.processor]  processor_config.json
 * @param {object} options.weights  byte-range reader over model.safetensors or the .gguf export
 */
export async function loadDiarizer({ abi, config, processor, weights, onProgress, signal }) {
  if (!Number.isSafeInteger(weights.size) || weights.size < 8) throw new Error('Invalid diarization weights size');
  signal?.throwIfAborted?.();
  const head = await weights.read(0, 4);
  const isGguf = textDecoder.decode(head) === 'GGUF';
  const tensors = isGguf ? await ggufTensors(weights) : await safetensorsTensors(weights);
  const total = tensors.reduce((sum, t) => sum + t.length, 0);
  const scratch = [];
  const put = (bytes) => {
    const size = Math.max(1, bytes.length);
    const ptr = abi.alloc(size);
    if (!ptr) throw abi.error(`WASM alloc failed for ${bytes.length} bytes`);
    scratch.push([ptr, size]);
    abi.copyBytesIn(ptr, bytes);
    return ptr;
  };
  const releaseScratch = () => { while (scratch.length) abi.free(...scratch.pop()); };
  let handle = 0;
  try {
    // Without a config.json, a Sortformer GGUF's metadata is the configuration.
    const sortformerGguf = isGguf && config == null && tensors.metadata?.['general.architecture'] === 'sortformer';
    if (config == null && !sortformerGguf) throw new Error('Diarization model is missing config.json');
    const [c, p] = await Promise.all([bytesOf(sortformerGguf ? JSON.stringify(tensors.metadata) : config), bytesOf(processor)]);
    signal?.throwIfAborted?.();
    handle = abi.invoke('diarization_create', [put(c), abi.size(c.length), put(p), abi.size(p.length)]);
    releaseScratch();
    let loaded = 0;
    let count = 0;
    for (const tensor of tensors) {
      signal?.throwIfAborted?.();
      const data = await weights.read(tensor.offset, tensor.length);
      signal?.throwIfAborted?.();
      if (data.length !== tensor.length) throw new Error(`Short read for ${tensor.name}`);
      const name = textEncoder.encode(tensor.name);
      const shape = new BigInt64Array(tensor.shape.map(BigInt));
      abi.invoke('diarization_register_tensor', [handle, put(name), abi.size(name.length), put(new Uint8Array(shape.buffer)), shape.length, tensor.type, put(data), abi.size(data.length)]);
      releaseScratch();
      loaded += tensor.length;
      count += 1;
      onProgress?.({ loaded, total, tensors: count });
    }
    signal?.throwIfAborted?.();
    abi.invoke('diarization_finalize', [handle]);
  } catch (error) {
    releaseScratch();
    if (handle && !abi.invalidated) abi.exports.diarization_unload(handle);
    throw error;
  }
  return { handle, format: isGguf ? 'gguf' : 'safetensors', weightBytes: total, tensorCount: tensors.length };
}

/**
 * Plan statistics of a loaded diarizer, or null when its forwards run
 * eagerly: { forwards, guidedForwards, segments, nodes, divergences }.
 */
export function diarizerPlanStats(abi, model) {
  if (!abi.exports.diarization_plan_stats) return null;
  const out = abi.alloc(5 * 8);
  if (!out) throw abi.error('WASM alloc failed');
  try {
    if (!abi.exports.diarization_plan_stats(model.handle, out)) return null;
    const [forwards, guidedForwards, segments, nodes, divergences] = Array.from(abi.view(Float64Array, out, 5));
    return { forwards, guidedForwards, segments, nodes, divergences };
  } finally {
    abi.free(out, 5 * 8);
  }
}

function callJson(abi, name, args, inputs = []) {
  const Ptr = abi.memoryModel === 'wasm64' ? BigUint64Array : Uint32Array;
  const ptrBytes = Ptr.BYTES_PER_ELEMENT;
  const owned = [];
  const resultPtr = abi.alloc(ptrBytes);
  if (!resultPtr) throw abi.error('WASM alloc failed');
  let jsonPtr = 0;
  let written = 0;
  try {
    const resolved = args.map((arg) => {
      if (!(arg instanceof Float32Array)) return arg;
      const size = Math.max(4, arg.length * 4);
      const ptr = abi.alloc(size);
      if (!ptr) throw abi.error(`WASM alloc failed for ${size} bytes`);
      owned.push([ptr, size]);
      abi.writeArray(Float32Array, ptr, arg);
      return ptr;
    });
    written = abi.offset(abi.invoke(name, [...resolved, resultPtr]));
    [jsonPtr] = abi.readCopy(Ptr, resultPtr, 1);
    return JSON.parse(textDecoder.decode(abi.readCopy(Uint8Array, jsonPtr, written)));
  } finally {
    if (written) abi.free(jsonPtr, written);
    abi.free(resultPtr, ptrBytes);
    for (const [ptr, size] of owned) abi.free(ptr, size);
  }
}

/** Diarize a whole recording of mono Float32 PCM at `sampleRate`. */
export function diarize(abi, model, pcm, sampleRate, { profile = 'offline', maxSpeakers = 8 } = {}) {
  if (!Number.isInteger(sampleRate) || sampleRate <= 0 || sampleRate > 0xffffffff) throw new RangeError('Invalid PCM sample rate');
  return callJson(abi, 'diarization_run_alloc', [model.handle, pcm, abi.size(pcm.length), sampleRate, profileId(profile), speakerLimit(maxSpeakers)]);
}

/**
 * A live stream of 16 kHz audio. `push` returns the regions that became
 * final (never revised later); `finish` returns the rest.
 */
export function openDiarizationStream(abi, model, { profile = 'low_latency', maxSpeakers = 8 } = {}) {
  const stream = abi.invoke('diarization_stream_open', [model.handle, profileId(profile), speakerLimit(maxSpeakers)]);
  let closed = false;
  function close() {
    if (closed) return;
    closed = true;
    if (!abi.invalidated) abi.exports.diarization_stream_close(stream);
  }
  return {
    push(pcm16k) {
      if (closed) throw new Error('Diarization stream is closed');
      try {
        return callJson(abi, 'diarization_stream_push_alloc', [stream, pcm16k, abi.size(pcm16k.length)]);
      } catch (error) {
        close();
        throw error;
      }
    },
    finish() {
      if (closed) throw new Error('Diarization stream is closed');
      try {
        return callJson(abi, 'diarization_stream_finish_alloc', [stream]);
      } finally {
        close();
      }
    },
    close,
  };
}

export function unloadDiarizer(abi, model) {
  if (model?.handle) abi.exports.diarization_unload(model.handle);
}
