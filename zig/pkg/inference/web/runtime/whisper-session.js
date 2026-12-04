// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import { inspectBundle } from './extraction-bundle.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();
export const WHISPER_ABI_VERSION = 2;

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

// Instantiated only on the thread that owns the model and linear memory.
export class WhisperSession {
  constructor(abi) {
    this.abi = abi;
    this.configs = new Map();
  }

  async loadModel(source, config) {
    const abi = this.abi;
    if (abi.exports.whisper_abi_version?.() !== WHISPER_ABI_VERSION) {
      throw Object.assign(new Error('Whisper WASM ABI mismatch; rebuild browser assets'), { code: 'RUNTIME_INCOMPATIBLE' });
    }
    const metadata = configObject(config);
    const configBytes = encoder.encode(typeof config === 'string' ? config : JSON.stringify(config));
    const bytes = source instanceof Uint8Array ? source : new Uint8Array(source instanceof Blob ? await source.arrayBuffer() : source);
    const handle = withBuffers(abi, alloc => abi.invoke('load_model_whisper', [
      alloc(bytes.length, Uint8Array, bytes), abi.size(bytes.length),
      alloc(configBytes.length, Uint8Array, configBytes), abi.size(configBytes.length),
    ]));
    this.configs.set(handle, metadata);
    return handle;
  }

  async load(files, precision, progress) {
    if (this.bundle) throw new Error('Unload the current Whisper model first');
    const info = await inspectBundle(files, precision);
    if (info.architecture !== 'whisper') throw new Error('Expected a Whisper bundle');
    const tokenizer = await info.files.get('tokenizer.json').text();
    const { controls } = info;
    const abi = this.abi;
    progress?.({ stage: 'weights', file: 'model.safetensors', loaded: 0, total: info.bytes });
    const model = await this.loadModel(info.files.get('model.safetensors'), info.config);
    try {
      const bytes = encoder.encode(tokenizer);
      const tok = withBuffers(abi, alloc => abi.invoke('load_tokenizer', [alloc(bytes.length, Uint8Array, bytes), abi.size(bytes.length)]));
      this.bundle = { model, tok, controls, config: info.config };
      progress?.({ stage: 'weights', file: 'model.safetensors', loaded: info.bytes, total: info.bytes });
      // File bytes and parsed assets remain on the owning thread.
      const { files: _, controls: _controls, ...publicInfo } = info;
      return publicInfo;
    } catch (error) {
      if (!abi.invalidated) {
        if (this.bundle) this.unload();
        else this.unloadModel(model);
      }
      throw error;
    }
  }

  unloadModel(handle) {
    this.configs.delete(handle);
    this.abi.invoke('unload_model', [handle]);
  }

  unload() {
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
      const input = alloc(mel.byteLength, Float32Array, mel);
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
      const hiddenPtr = alloc(hidden.byteLength, Float32Array, hidden);
      const maskPtr = alloc(attention.byteLength, BigInt64Array, attention);
      const output = alloc(count * 4);
      abi.invoke('whisper_decode', [model, tokensPtr, abi.size(tokens.length), hiddenPtr, abi.size(hidden.length),
        maskPtr, abi.size(attention.length), batch, decSeq, encSeq, output, abi.size(count)]);
      return abi.readCopy(Float32Array, output, count);
    });
  }

  transcribe({ samples, sampleRate, channels }, maxTokens) {
    const abi = this.abi;
    if (!this.bundle) throw new Error('Load a Whisper bundle before transcribing');
    const { model, tok, controls, config } = this.bundle;
    const available = config.max_target_positions - controls.prefix.length;
    const budget = maxTokens === undefined ? Math.min(96, available) : maxTokens;
    if (!Number.isInteger(budget) || budget <= 0 || budget > available) {
      throw new RangeError(`max_tokens must be an integer between 1 and ${available}`);
    }
    const start = performance.now();
    const text = withBuffers(abi, alloc => {
      const encSeq = config.max_source_positions;
      const hiddenCount = checkedElements(encSeq, config.d_model);
      const hidden = alloc(hiddenCount * 4);
      withBuffers(abi, temp => {
        const pcm = temp(samples.byteLength, Float32Array, samples);
        const mel = temp(abi.invoke('audio_whisper_mel_size') * 4);
        const meta = temp(8);
        const melCount = abi.invoke('audio_whisper_mel_interleaved', [pcm, abi.size(samples.length), sampleRate, channels, mel, meta]);
        const [bins, frames] = abi.view(Uint32Array, meta, 2);
        if (bins !== config.num_mel_bins || Math.ceil(frames / 2) !== encSeq) {
          throw new Error('Whisper mel dimensions do not match the checkpoint');
        }
        abi.invoke('whisper_encode', [model, mel, abi.size(melCount), 1, frames, hidden, abi.size(hiddenCount)]);
      });
      const mask = alloc(encSeq * 8);
      abi.view(BigInt64Array, mask, encSeq).fill(1n);
      const maxRows = controls.prefix.length + budget - 1;
      const tokens = alloc(maxRows * 8);
      abi.writeArray(BigInt64Array, tokens, int64(controls.prefix));
      const logitCapacity = checkedElements(maxRows, config.vocab_size);
      const logits = alloc(logitCapacity * 4);
      const outputIds = [];
      for (let step = 0; step < budget; step++) {
        const rows = controls.prefix.length + step;
        const written = abi.invoke('whisper_decode', [model, tokens, abi.size(rows), hidden, abi.size(hiddenCount),
          mask, abi.size(encSeq), 1, rows, encSeq, logits, abi.size(logitCapacity)]);
        const token = selectWhisperToken(abi.view(Float32Array, logits, written), config.vocab_size, controls, step === 0);
        if (token === null) break;
        outputIds.push(token);
        if (step + 1 < budget) abi.view(BigInt64Array, tokens, maxRows)[rows] = BigInt(token);
      }
      if (outputIds.length === 0) return '';
      const ids = Int32Array.from(outputIds);
      const lenPtr = alloc(4);
      const ptr = abi.invoke('decode_tokens', [tok, alloc(ids.byteLength, Int32Array, ids), abi.size(ids.length), lenPtr]);
      const len = abi.view(Uint32Array, lenPtr, 1)[0];
      try { return decoder.decode(abi.view(Uint8Array, ptr, len)).trim(); }
      finally { abi.free(ptr, len); }
    });
    return { value: { text }, elapsedMs: performance.now() - start, wasmBytes: abi.exports.memory.buffer.byteLength };
  }
}
