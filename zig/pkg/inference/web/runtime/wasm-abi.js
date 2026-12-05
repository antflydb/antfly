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

const FALLIBLE_EXPORTS = new Set([
  'wasm_alloc', 'projector_kind', 'extraction_live_bytes',
  'audio_whisper_mel', 'audio_whisper_mel_interleaved', 'audio_clap_features', 'audio_clap_features_interleaved',
  'load_model_gguf', 'load_projector_gguf', 'load_model_safetensors', 'load_model_gliner', 'embed',
  'load_tokenizer', 'load_tokenizer_gguf', 'gguf_chat_template', 'tokenize', 'tokenize_pair', 'tokenize_raw',
  'decode_tokens', 'render_chat_prompt', 'rerank', 'gliner', 'load_model_clip', 'clip_embed_text',
  'clip_embed_image', 'preprocess_image', 'load_model_whisper', 'whisper_encode', 'whisper_decode',
  'whisper_request_create', 'whisper_request_step',
  'load_model_clap', 'clap_embed_text', 'clap_embed_audio', 'load_model_florence', 'florence_encode',
  'florence_encode_text', 'florence_decode', 'load_model_gpt', 'create_model_gpt', 'register_weight',
  'register_weight_gguf', 'register_weight_gguf_owned', 'register_weight_gguf_gpu', 'load_model_gpt_gguf',
  'gpt_config_json_from_gguf', 'gpt_forward', 'gpt_create_kv_cache', 'gpt_create_kv_cache_ex',
  'gpt_forward_cached', 'load_model_t5', 't5_encode', 't5_decode', 't5_create_kv_cache', 't5_forward_cached',
  'gpt_vision_encode', 'gpt_projector_vision_encode', 'gpt_projector_image_encode', 'gpt_projector_audio_encode',
  'gpt_forward_multimodal', 'gpt_forward_cached_multimodal', 'gpt_forward_multimodal_gemma4',
  'gpt_forward_cached_multimodal_gemma4', 'extraction_create', 'extraction_tokenizer',
  'extraction_glide_readout', 'extraction_weight', 'extraction_finalize', 'extraction_run', 'inference_run',
]);

export function serializeWasmError(error) {
  return {
    name: error.name,
    message: error.message,
    code: error.code,
    fatal: error.fatal === true,
    operation: error.operation,
    cause: error.cause ? serializeWasmError(error.cause) : undefined,
  };
}

export function deserializeWasmError(value) {
  const ErrorType = value.name === 'RuntimeError' ? WebAssembly.RuntimeError : Error;
  const error = new ErrorType(value.message, value.cause ? { cause: deserializeWasmError(value.cause) } : undefined);
  error.name = value.name ?? 'Error';
  return Object.assign(error, { code: value.code, fatal: value.fatal === true, operation: value.operation });
}

function detectMemoryModel(wasm) {
  try {
    const ptr = wasm.wasm_alloc(0);
    if (typeof ptr === 'number') {
      if (ptr) wasm.wasm_dealloc(ptr, 0);
      return 'wasm32';
    }
  } catch (_) {
    // Fall through to wasm64 probe.
  }

  try {
    const ptr = wasm.wasm_alloc(0n);
    if (typeof ptr === 'bigint') {
      if (ptr) wasm.wasm_dealloc(ptr, 0n);
      return 'wasm64';
    }
  } catch (_) {
    // Give the caller a clearer error below.
  }

  throw new Error('Unable to determine WASM host ABI for Antfly inference module');
}

export function createWasmAbi(wasm, { onFatal } = {}) {
  const memoryModel = detectMemoryModel(wasm);
  const isWasm64 = memoryModel === 'wasm64';
  if (!['inference_error_ptr', 'inference_error_len', 'inference_error_kind'].every(name => typeof wasm[name] === 'function')) {
    throw Object.assign(new Error('Inference WASM diagnostics ABI mismatch; prepare matching runtime assets'), { code: 'RUNTIME_INCOMPATIBLE', fatal: true });
  }
  const decoder = new TextDecoder();
  let lastFailure = null;
  let invalidated = null;

  function diagnostic() {
    const length = offset(wasm.inference_error_len());
    return length ? decoder.decode(view(Uint8Array, wasm.inference_error_ptr(), length)) : '';
  }

  function assertValid() {
    if (invalidated) throw invalidated;
  }

  function call(operation, args, checked) {
    assertValid();
    const fallible = checked || FALLIBLE_EXPORTS.has(operation);
    if (fallible && operation !== 'wasm_alloc') {
      if (lastFailure?.operation === 'wasm_alloc') check();
      lastFailure = null;
    }
    let result;
    try {
      result = wasm[operation](...args);
    } catch (cause) {
      if (!(cause instanceof WebAssembly.RuntimeError) && !cause?.fatal) throw cause;
      // A returned error is not evidence for an engine trap. Only the panic
      // handler can mark a diagnostic as belonging to the trap.
      const detail = wasm.inference_error_kind() === 2 ? diagnostic() : '';
      invalidated = Object.assign(
        new Error(`${operation} trapped: ${detail || cause.message}; reload the model`, { cause }),
        { fatal: true, operation },
      );
      onFatal?.(invalidated);
      throw invalidated;
    }
    if (fallible && (result === 0 || result === 0n) && wasm.inference_error_kind() === 1) {
      lastFailure = Object.assign(new Error(`${operation} failed: ${diagnostic()}`), { operation });
      if (checked) check();
    }
    return result;
  }

  function invoke(operation, args = []) {
    return call(operation, args, true);
  }

  function error(fallback) {
    if (invalidated) return invalidated;
    const failure = lastFailure;
    lastFailure = null;
    return failure ?? (fallback instanceof Error ? fallback : new Error(fallback));
  }

  function check() {
    if (lastFailure) throw error();
  }

  // Legacy callers check sentinels after releasing their buffers. Capture the
  // diagnostic at invocation, but let abi.error() throw it after that cleanup.
  const exports = Object.create(null);
  for (const [name, value] of Object.entries(wasm)) {
    exports[name] = typeof value === 'function' ? (...args) => call(name, args, false) : value;
  }

  function size(value) {
    if (!Number.isInteger(value) || value < 0) {
      throw new Error(`Invalid WASM size: ${value}`);
    }
    if (isWasm64) return BigInt(value);
    if (value > 0xffffffff) {
      throw new Error(`WASM32 size exceeds 4GB ceiling: ${value}`);
    }
    return value;
  }

  function offset(ptr) {
    if (typeof ptr === 'bigint') {
      if (ptr < 0n || ptr > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error(`WASM pointer exceeds JS safe integer range: ${ptr}`);
      }
      return Number(ptr);
    }
    return isWasm64 ? ptr : ptr >>> 0;
  }

  function alloc(byteLen) {
    return call('wasm_alloc', [size(byteLen)], false);
  }

  function free(ptr, byteLen) {
    if (!ptr || invalidated) return;
    call('wasm_dealloc', [ptr, size(byteLen)], false);
  }

  function view(Type, ptr, length) {
    assertValid();
    return new Type(wasm.memory.buffer, length === 0 ? 0 : offset(ptr), length);
  }

  function copyBytesIn(ptr, bytes) {
    if (!ptr && bytes.length) check();
    view(Uint8Array, ptr, bytes.length).set(bytes);
  }

  function writeArray(Type, ptr, values) {
    if (!ptr && values.length) check();
    view(Type, ptr, values.length).set(values);
  }

  function readCopy(Type, ptr, length) {
    const out = new Type(length);
    if (length !== 0) out.set(view(Type, ptr, length));
    return out;
  }

  return {
    memoryModel,
    exports,
    invoke,
    error,
    check,
    get invalidated() { return invalidated !== null; },
    diagnostic,
    assertValid,
    isWasm64,
    size,
    offset,
    alloc,
    free,
    view,
    copyBytesIn,
    writeArray,
    readCopy,
  };
}
