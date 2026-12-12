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

// Browser bundle inspection is independent of the inference implementation.

import { resolveAdapter } from './model-adapters.js';
import { configurationReason } from './model-configuration.js';
const decoder = new TextDecoder('utf-8', { fatal: true });
export const LIMITS = Object.freeze({ file: 3 * 1024 ** 3, bundle: 3 * 1024 ** 3, header: 16 * 1024 ** 2, tensor: 512 * 1024 ** 2, text: 256 * 1024, schema: 64 * 1024 });
const blockTypes = new Map([[0, [1, 4]], [1, [1, 2]], [2, [32, 18]], [8, [32, 34]], [12, [256, 144]], [30, [1, 2]]]);
function integer(n, max = Number.MAX_SAFE_INTEGER) {
  if (!Number.isSafeInteger(n) || n < 0 || n > max) throw new Error('Invalid or oversized bundle integer');
  return n;
}
function byteLength(shape, kind) {
  const block = blockTypes.get(kind);
  // Scalars (shape []) hold one element; checkpoints use them for per-layer
  // clip bounds, e.g. EmbeddingGemma 2's audio tower. Block-quantized types
  // still need a block-aligned row.
  if (!block || shape.length > 4 || shape.some(n => !Number.isSafeInteger(n) || n <= 0)) throw new Error('Unsupported tensor shape or precision');
  const n = shape.reduce((a, b) => integer(a * b), 1);
  if ((shape.length ? shape.at(-1) : 1) % block[0]) throw new Error('Quantized tensor row is not block-aligned');
  return integer(n / block[0] * block[1], LIMITS.tensor);
}
export function normalizeFiles(files) {
  const pairs = files instanceof Map ? [...files] : Array.from(files, file => [file.webkitRelativePath || file.name, file]);
  // Folder selection includes the selected root directory. Strip it exactly
  // once, preserving encoder_config/config.json and variant subdirectories.
  const root = pairs.length && pairs.every(([p]) => p.includes('/') && p.split('/')[0] === pairs[0][0].split('/')[0]) ? pairs[0][0].split('/')[0] + '/' : '';
  const result = new Map();
  let total = 0;
  for (let [path, file] of pairs) {
    if (path.split('/').includes('..')) throw new Error('Unsafe bundle path');
    if (root) path = path.slice(root.length);
    if (path.startsWith('/') || path.includes('\\') || path.split('/').some(p => p === '..' || !p)) throw new Error('Unsafe bundle path');
    if (result.has(path)) throw new Error(`Duplicate bundle path: ${path}`);
    integer(file.size, LIMITS.file);
    total += file.size;
    // Irrelevant files in a directory are not loaded into WASM.
    result.set(path, file);
  }
  return result;
}
export async function readJson(files, path, max = 1024 * 1024) {
  const file = files.get(path);
  if (!file || file.size > max) throw new Error(`Missing or oversized ${path}`);
  return JSON.parse(await file.text());
}
// Catalog restrictions remain separate from pinned model manifests. Neither
// declaration can broaden the other when both specify the same field.
export async function readModelManifest(files) {
  const manifest = files.has('model_manifest.json') ? await readJson(files, 'model_manifest.json') : undefined;
  if (!files.has('antfly_catalog.json')) return manifest;
  const catalog = await readJson(files, 'antfly_catalog.json', 65536);
  const result = { ...manifest };
  for (const key of ['tasks', 'capabilities']) {
    const values = catalog[key];
    if (values === undefined) continue;
    if (!Array.isArray(values) || values.some(v => typeof v !== 'string')) throw new Error('Invalid catalog capability metadata');
    const declared = manifest?.[key];
    if (declared !== undefined && (!Array.isArray(declared) || declared.some(v => typeof v !== 'string'))) throw new Error('Invalid model capability metadata');
    result[key] = declared === undefined ? values : declared.filter(v => values.includes(v));
  }
  return result;
}
function whisperControls(config, tokenizer) {
  const { vocab_size: vocab } = config;
  const valid = id => Number.isInteger(id) && id >= 0 && id < vocab;
  const added = tokenizer.added_tokens ?? [];
  if (!Array.isArray(added)) throw new Error('Invalid added_tokens in Whisper tokenizer.json');
  const noTimestamps = config.no_timestamps_token_id ?? added.find(token => token?.content === '<|notimestamps|>')?.id;
  const eos = new Set([config.eos_token_id].flat().filter(valid));
  const prefix = [config.decoder_start_token_id];
  const forced = config.forced_decoder_ids ?? [];
  if (!Array.isArray(forced)) throw new Error('Invalid Whisper forced_decoder_ids in config.json');
  for (const pair of forced) {
    if (!Array.isArray(pair) || pair[0] !== prefix.length || !valid(pair[1])) {
      throw new Error('Invalid Whisper forced_decoder_ids in config.json');
    }
    prefix.push(pair[1]);
  }
  if (valid(noTimestamps) && !prefix.includes(noTimestamps)) prefix.push(noTimestamps);
  if (!prefix.every(valid) || !eos.size || !valid(noTimestamps) || prefix.length >= config.max_target_positions) {
    throw new Error('Whisper requires valid start, EOS and no-timestamps tokens and room after the prompt; check config.json and tokenizer.json');
  }
  const suppressed = new Set([...(config.suppress_tokens ?? []), ...prefix]);
  // suppress_tokens also lists ordinary text the model should not write, so controls are kept apart.
  const control = new Set([...prefix, ...eos]);
  for (const token of added) {
    if (token?.special || /^<\|.*\|>$/.test(token?.content)) {
      suppressed.add(token.id);
      control.add(token.id);
    }
  }
  // EOS remains valid before any text, even when listed in begin_suppress_tokens.
  for (const id of eos) suppressed.delete(id);
  const beginSuppressed = new Set((config.begin_suppress_tokens ?? []).filter(id => !eos.has(id)));
  // Opens the previous-text slot that a transcription prompt fills; absent from some checkpoints.
  const startOfPrev = added.find(token => token?.content === '<|startofprev|>')?.id;
  return { prefix, suppressed, beginSuppressed, eos, timestampStart: noTimestamps + 1, control, startOfPrev: valid(startOfPrev) ? startOfPrev : undefined };
}

export async function inspectWhisperBundle(files, config, precision, signal, descriptor) {
  signal?.throwIfAborted();
  descriptor ??= resolveAdapter(config, config, await readModelManifest(files));
  if (!descriptor.availability.available) throw Object.assign(new Error(descriptor.availability.reason), { code: descriptor.availability.code });
  const tokenizer = await readJson(files, 'tokenizer.json', 32 * 1024 ** 2);
  const vocabulary = tokenizer.model?.vocab;
  let hasVocabulary = false;
  if (vocabulary && typeof vocabulary === 'object' && !Array.isArray(vocabulary))
    for (const token in vocabulary) { hasVocabulary = true; break; }
  if (tokenizer.model?.type !== 'BPE' || !hasVocabulary)
    throw new Error('Whisper requires a BPE tokenizer.json with a vocabulary');
  const controls = whisperControls(config, tokenizer);
  const file = files.get('model.safetensors');
  if (!file) throw new Error('Whisper requires model.safetensors');
  const tensors = await tensorDirectory(file, 'safetensors');
  const selectedPrecision = tensors.some(t => t.kind === 30) ? 'bf16' : tensors.some(t => t.kind === 1) ? 'fp16' : 'fp32';
  if (precision && precision !== selectedPrecision) throw new Error(`Whisper model.safetensors uses ${selectedPrecision}, not ${precision}`);
  for (const name of ['model.encoder.conv1.weight', 'model.encoder.conv2.weight', 'model.encoder.embed_positions.weight', 'model.decoder.embed_tokens.weight', 'model.decoder.embed_positions.weight'])
    if (!tensors.some(t => t.name === name)) throw new Error(`Whisper model.safetensors is missing ${name}`);
  const receipt = files.has('antfly_inference_bundle.json')
    ? await readJson(files, 'antfly_inference_bundle.json', 65536) : null;
  if (receipt?.precision && receipt.precision !== selectedPrecision) throw new Error('Whisper receipt precision mismatch');
  signal?.throwIfAborted();
  integer(file.size, LIMITS.bundle);
  return { ...descriptor, runtimeArchitecture: 'whisper', architecture: 'whisper', config, encoderConfig: config, precision: selectedPrecision, weights: ['model.safetensors'], bytes: file.size, files, controls, receipt, qualified: false };
}
export async function inspectParakeetBundle(files, config, precision, signal, descriptor) {
  signal?.throwIfAborted();
  descriptor ??= resolveAdapter(config, config, await readModelManifest(files));
  if (!descriptor.availability.available) throw Object.assign(new Error(descriptor.availability.reason), { code: descriptor.availability.code });
  const tokenizer = await readJson(files, 'tokenizer.json', 32 * 1024 ** 2);
  if (tokenizer.model?.type !== 'BPE' || !tokenizer.model.vocab || Array.isArray(tokenizer.model.vocab) ||
      typeof tokenizer.model.vocab !== 'object' || !Object.keys(tokenizer.model.vocab).length)
    throw new Error('Parakeet requires a BPE tokenizer.json with a vocabulary');
  const processorPath = files.has('preprocessor_config.json') ? 'preprocessor_config.json'
    : files.has('processor_config.json') ? 'processor_config.json' : null;
  const processor = processorPath ? await readJson(files, processorPath) : undefined;
  const features = processor?.feature_extractor ?? processor;
  const sampleRate = features?.sampling_rate ?? 16000;
  if (!Number.isSafeInteger(sampleRate) || sampleRate <= 0 || sampleRate > 0xffffffff)
    throw new Error('Invalid Parakeet preprocessor sampling_rate');
  if (features?.feature_size !== undefined && features.feature_size !== (config.encoder_config.num_mel_bins ?? 80))
    throw new Error('Parakeet preprocessor feature_size does not match encoder num_mel_bins');
  const precisions = ['q4_0', 'q4_k', 'q8_0', 'fp16', 'bf16', 'fp32'];
  if (precision && !precisions.includes(precision)) throw new Error(`Unsupported Parakeet precision: ${precision}`);
  const paths = [...files.keys()].filter(path => path === 'model.safetensors' || /\.gguf$/i.test(path));
  if (!paths.length) throw new Error('Parakeet requires model.safetensors or a .gguf file');
  const candidates = [];
  for (const path of paths) {
    signal?.throwIfAborted();
    // Dense SafeTensors cannot satisfy a quantized precision request.
    if (precision?.startsWith('q') && path.endsWith('.safetensors')) continue;
    const tensors = await tensorDirectory(files.get(path), path.endsWith('.safetensors') ? 'safetensors' : 'gguf', true);
    const kinds = new Set(tensors.map(t => t.kind));
    const selected = kinds.has(2) ? 'q4_0' : kinds.has(12) ? 'q4_k' : kinds.has(8) ? 'q8_0'
      : kinds.has(30) ? 'bf16' : kinds.has(1) ? 'fp16' : 'fp32';
    if (!precision || selected === precision) candidates.push({ path, precision: selected, bytes: files.get(path).size });
  }
  // A full-precision 0.6B checkpoint exceeds wasm32 memory. Prefer compressed
  // weights even when the directory also contains the upstream SafeTensors.
  candidates.sort((a, b) => precisions.indexOf(a.precision) - precisions.indexOf(b.precision) || a.bytes - b.bytes || a.path.localeCompare(b.path));
  const selected = candidates[0];
  if (!selected) throw new Error(`No Parakeet weights with precision ${precision}`);
  if (selected.bytes >= 2 * 1024 ** 3)
    throw new Error('Parakeet weights exceed wasm32 memory; select compressed q4_0, q8_0 or fp16 weights with room for transcription');
  const receipt = files.has('antfly_inference_bundle.json') ? await readJson(files, 'antfly_inference_bundle.json', 65536) : null;
  if (receipt?.precision && receipt.precision !== selected.precision) throw new Error('Parakeet receipt precision mismatch');
  signal?.throwIfAborted();
  return { ...descriptor, runtimeArchitecture: 'parakeet', architecture: 'parakeet', config, encoderConfig: config.encoder_config,
    processor, sampleRate, precision: selected.precision, weights: [selected.path], bytes: selected.bytes, files, receipt, qualified: false };
}

export async function inspectBundle(input, precision, signal) {
  const files = normalizeFiles(input);
  // Accept both the native importer layout and the pinned upstream folder.
  const upstreamLaya = !files.has('config.json') && files.has('rl_agent_config.json') && files.has('encoder/config.json');
  let config = await readJson(files, upstreamLaya ? 'encoder/config.json' : 'config.json');
  if (config.model_type === 'whisper') return inspectWhisperBundle(files, config, precision, signal);
  if (['parakeet_ctc', 'parakeet_tdt'].includes(config.model_type)) return inspectParakeetBundle(files, config, precision, signal);
  if (upstreamLaya) {
    const laya = await readJson(files, 'rl_agent_config.json');
    for (const name of ['tokenizer.json', 'tokenizer_config.json']) {
      const file = files.get(`tokenizer/${name}`);
      if (!file) throw new Error(`Missing tokenizer/${name}`);
      files.set(name, file);
    }
    const tokenConfig = await readJson(files, 'tokenizer_config.json');
    const mask = tokenConfig.mask_token ?? '[MASK]';
    laya.mask_token = typeof mask === 'string' ? mask : mask.content;
    config = { ...config, laya };
  }
  if (files.has('decision_config.json')) config = { ...config, glideDecision: await readJson(files, 'decision_config.json') };
  const isLaya = ['modernbert', 'modern_bert'].includes(config.model_type) && config.laya && typeof config.laya === 'object';
  if (isLaya) {
    for (const key of ['attention_bias', 'mlp_bias', 'norm_bias']) if (config[key]) throw new Error(`Unsupported Laya encoder: ${key}`);
    for (const [kind, key] of [['full_attention', 'global_rope_theta'], ['sliding_attention', 'local_rope_theta']]) {
      const params = config.rope_parameters?.[kind];
      if (params) {
        if (params.rope_type && params.rope_type !== 'default') throw new Error('Unsupported Laya RoPE scaling');
        config[key] = params.rope_theta;
      }
    }
  }
  const isEmbedding = ['embedding_gemma2', 'embedding_gemma2_text'].includes(config.model_type);
  const encoderConfig = config.glideDecision || isLaya || isEmbedding ? config : await readJson(files, 'encoder_config/config.json');
  await readJson(files, 'tokenizer_config.json');
  if (!files.has('tokenizer.json') || files.get('tokenizer.json').size > 32 * 1024 ** 2) throw new Error('Missing or oversized tokenizer.json');
  const manifest = await readModelManifest(files);
  const descriptor = resolveAdapter(config, encoderConfig, manifest);
  if (!descriptor.availability.available) throw Object.assign(new Error(descriptor.availability.reason), { code: descriptor.availability.code });
  const architecture = descriptor.adapter;
  const variants = [...files.keys()].filter(p => /(^|\/)model\.gguf$/.test(p) || /(^|\/)encoder_model\.gguf$/.test(p));
  let weights;
  if (architecture === 'glide') {
    if (!files.has('readout.safetensors') || files.get('readout.safetensors').size > 4 * 1024 ** 2)
      throw new Error('Missing or oversized GLiDE readout');
    const index = await readJson(files, 'model.safetensors.index.json');
    weights = [...new Set(Object.values(index.weight_map ?? {}))];
    if (weights.length !== 1 || !/^model-\d+-of-\d+\.safetensors$/.test(weights[0]) || !files.has(weights[0]))
      throw new Error('GLiDE requires a complete single-shard encoder');
  } else if (architecture === 'embedding_similarity') {
    for (const path of ['processor_config.json', 'config_sentence_transformers.json', '1_Pooling/config.json']) await readJson(files, path);
    if (!files.has('model.safetensors')) throw new Error('EmbeddingGemma2 requires model.safetensors');
    weights = ['model.safetensors'];
  } else if (architecture === 'laya') {
    if (!files.has('model.safetensors')) throw new Error('Laya requires a complete model.safetensors');
    weights = ['model.safetensors'];
  } else if (architecture === 'boundary') {
    weights = files.has('model.gguf') ? ['model.gguf'] : files.has('model.safetensors') ? ['model.safetensors'] : variants.filter(p => !p.endsWith('encoder_model.gguf'));
  } else if (files.has('model.safetensors')) weights = ['model.safetensors'];
  else {
    const encoders = [...files.keys()].filter(p => /(^|\/)(encoder_model(?:-[^/]+)?|gliner2-encoder\.[^/]+)\.gguf$/.test(p));
    const candidates = precision ? encoders.filter(p => p.toLowerCase().replaceAll('-', '_').includes(precision.toLowerCase())) : encoders;
    if (candidates.length !== 1) throw new Error('Select a directory containing exactly one complete encoder/head precision pair');
    const encoder = candidates[0];
    const matchingHead = encoder.replace('encoder_model', 'head_model').replace('gliner2-encoder.', 'gliner2-head.');
    const heads = [...new Set([matchingHead, ...(architecture === 'decide' ? [encoder.slice(0, encoder.lastIndexOf('/') + 1) + 'gliner_head.gguf'] : [])])].filter(p => files.has(p));
    if (heads.length !== 1) throw new Error('Select exactly one head GGUF matching the encoder precision');
    weights = [encoder, heads[0]];
  }
  if (architecture === 'boundary' && weights.length !== 1) throw new Error('Select exactly one boundary model variant');
  let receipt = null;
  if (files.has('antfly_inference_bundle.json')) receipt = await readJson(files, 'antfly_inference_bundle.json', 65536);
  const layaTensors = (['glide', 'laya', 'embedding_similarity'].includes(architecture) || (architecture === 'decide' && ['modernbert', 'modern_bert'].includes(encoderConfig.model_type))) && weights[0].endsWith('.safetensors') && !precision ? await tensorDirectory(files.get(weights[0]), 'safetensors') : null;
  const layaPrecision = layaTensors ? (layaTensors.some(t => t.kind === 30) ? 'bf16' : layaTensors.some(t => t.kind === 1) ? 'fp16' : 'fp32') : null;
  const selectedPrecision = precision || receipt?.precision || layaPrecision || (weights.every(p => p.endsWith('.safetensors')) ? 'fp32' : /q4_k/i.test(weights[0]) ? 'q4_k' : /q8_0/i.test(weights[0]) ? 'q8_0' : /q4_0/i.test(weights[0]) ? 'q4_0' : null);
  if (!['fp32', 'fp16', 'bf16', 'fp16_encoder', 'q8_0', 'q4_k', 'q4_0'].includes(selectedPrecision)) throw new Error('Unknown precision: provide a bundle receipt or select precision explicitly');
  if (architecture === 'laya' && !['fp16', 'fp32', 'bf16'].includes(selectedPrecision)) throw new Error('Laya supports dense FP16/FP32/BF16 SafeTensors, not GLiNER quantized bundles');
  if (!['glide', 'laya', 'embedding_similarity'].includes(architecture) && !(architecture === 'decide' && ['modernbert', 'modern_bert'].includes(encoderConfig.model_type)) && selectedPrecision === 'bf16') throw new Error('BF16 browser bundles are supported for Laya/OpenDecider');
  if (architecture === 'embedding_similarity' && !['bf16', 'fp32'].includes(selectedPrecision)) throw new Error('EmbeddingGemma2 supports native BF16/FP32 SafeTensors');
  if (architecture === 'boundary' && ['modernbert', 'modern_bert'].includes(encoderConfig.model_type) && selectedPrecision !== 'fp32') throw new Error('ModernBERT boundary requires its native FP32 artifact profile');
  const reason = await configurationReason(files, config, encoderConfig, selectedPrecision, signal);
  if (reason) throw Object.assign(new Error(reason), { code: 'UNSUPPORTED_ARCHITECTURE' });
  const bytes = weights.reduce((sum, p) => sum + files.get(p).size, 0);
  integer(bytes, LIMITS.bundle);
  // Packed attention uses main's segment-aware CPU implementation. Keep a
  // whole request on CPU rather than crossing the GPU bridge per segment.
  const cpuReason = architecture === 'embedding_similarity' ? 'EmbeddingGemma2 uses WASM CPU segment attention.' : architecture === 'decide' && ['modernbert', 'modern_bert'].includes(encoderConfig.model_type) ? 'ModernBERT marker decisions use WASM CPU.' : architecture === 'laya' && config.laya.packing?.mode && config.laya.packing.mode !== 'none'
    ? 'Packed Laya uses WASM CPU segment attention.'
    : architecture === 'laya' && selectedPrecision !== 'fp16' ? 'Laya GPU residency requires an FP16 bundle; this bundle uses WASM CPU.' : undefined;
  return { ...descriptor, runtimeArchitecture: descriptor.architecture, architecture, config, encoderConfig, precision: selectedPrecision, weights, bytes, files, receipt, qualified: false, cpuReason };
}

export async function tensorDirectory(file, format, skipBatchCounters = false) {
  if (!file.size || file.size > LIMITS.file) throw new Error('Invalid weight file size');
  let tensors = [];
  let dataOffset;
  if (format === 'safetensors') {
    const prefix = new DataView(await file.slice(0, 8).arrayBuffer());
    const size = integer(Number(prefix.getBigUint64(0, true)), LIMITS.header);
    dataOffset = 8 + size;
    if (dataOffset > file.size) throw new Error('Truncated SafeTensors header');
    const header = JSON.parse(await file.slice(8, dataOffset).text());
    for (const [name, value] of Object.entries(header)) {
      if (name === '__metadata__' || (skipBatchCounters && name.endsWith('num_batches_tracked'))) continue;
      const kind = { F32: 0, F16: 1, BF16: 30 }[value.dtype];
      if (kind === undefined) throw new Error(`Unsupported SafeTensors dtype: ${value.dtype}`);
      const [start, end] = value.data_offsets;
      const length = byteLength(value.shape, kind);
      if (integer(end) - integer(start) !== length) throw new Error(`Invalid tensor byte length: ${name}`);
      tensors.push({ name, shape: value.shape, kind, start: dataOffset + start, end: dataOffset + end });
    }
  } else {
    const data = new Uint8Array(await file.slice(0, LIMITS.header).arrayBuffer());
    const view = new DataView(data.buffer);
    let at = 0;
    const take = n => { integer(n); const start = at; at += n; if (at > data.length) throw new Error('Truncated or oversized GGUF header'); return start; };
    const u32 = () => view.getUint32(take(4), true);
    const u64 = () => integer(Number(view.getBigUint64(take(8), true)));
    const string = () => { const n = integer(u64(), LIMITS.header); return decoder.decode(data.subarray(take(n), at)); };
    const value = (kind, depth = 0) => {
      if (depth > 4) throw new Error('GGUF metadata nesting limit');
      if (kind === 8) return string();
      if (kind === 9) { const type = u32(); const n = integer(u64(), 1000000); for (let i = 0; i < n; i++) value(type, depth + 1); return; }
      if (kind === 4) return u32();
      const width = { 0: 1, 1: 1, 2: 2, 3: 2, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8 }[kind];
      if (!width) throw new Error('Unsupported GGUF metadata type');
      take(width);
    };
    if (u32() !== 0x46554747 || u32() !== 3) throw new Error('Expected GGUF v3');
    const count = integer(u64(), 2048), metadataCount = integer(u64(), 100000);
    let alignment = 32;
    for (let i = 0; i < metadataCount; i++) {
      const key = string(), kind = u32(), item = value(kind);
      if (key === 'general.alignment') alignment = item;
    }
    if (!Number.isInteger(alignment) || alignment < 1 || alignment > 4096 || alignment & (alignment - 1)) throw new Error('Invalid GGUF alignment');
    for (let i = 0; i < count; i++) {
      const name = string(), rank = integer(u32(), 4), dims = [];
      for (let j = 0; j < rank; j++) dims.push(u64());
      const kind = u32(), offset = u64(), shape = dims.reverse();
      const length = byteLength(shape, kind);
      if (offset % alignment) throw new Error('Unaligned GGUF tensor');
      tensors.push({ name, shape, kind, start: offset, end: offset + length });
    }
    dataOffset = Math.ceil(at / alignment) * alignment;
    tensors = tensors.map(t => ({ ...t, start: t.start + dataOffset, end: t.end + dataOffset }));
  }
  if (!tensors.length || tensors.length > 2048) throw new Error('Invalid tensor inventory');
  const names = new Set();
  let previousEnd = dataOffset;
  for (const t of tensors.sort((a, b) => a.start - b.start)) {
    if (!t.name || names.has(t.name) || t.start < previousEnd || t.end > file.size || !Number.isSafeInteger(t.end)) throw new Error(`Invalid, duplicate, overlapping or truncated tensor: ${t.name}`);
    previousEnd = t.end;
    names.add(t.name);
  }
  return tensors;
}
