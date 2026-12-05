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

const decoder = new TextDecoder();
const activeHashes = new WeakMap();

// Extraction and Whisper share a single incremental SHA-256 state per instance.
export async function hashBundleFile(abi, file, onProgress) {
  const previous = activeHashes.get(abi);
  const job = (async () => {
    if (previous) await previous.catch(() => {});
    abi.invoke('extraction_hash_begin');
    const chunkSize = 8 * 1024 ** 2;
    for (let at = 0; at < file.size; at += chunkSize) {
      const bytes = new Uint8Array(await file.slice(at, at + chunkSize).arrayBuffer());
      const ptr = abi.invoke('wasm_alloc', [abi.size(bytes.length)]);
      try {
        abi.copyBytesIn(ptr, bytes);
        abi.invoke('extraction_hash_update', [ptr, abi.size(bytes.length)]);
      } finally { abi.free(ptr, bytes.length); }
      onProgress?.(at + bytes.length);
    }
    return decoder.decode(abi.view(Uint8Array, abi.invoke('extraction_hash_end'), 64));
  })();
  activeHashes.set(abi, job);
  try { return await job; }
  finally { if (activeHashes.get(abi) === job) activeHashes.delete(abi); }
}

export async function verifyBundlePins(abi, bundle, progress) {
  const verified = new Map();
  for (const pin of bundle.receipt?.files ?? []) {
    if (verified.has(pin.path)) throw new Error(`Duplicate integrity pin: ${pin.path}`);
    const file = bundle.files.get(pin.path);
    if (!file || pin.size_bytes !== file.size) throw new Error(`Integrity check failed: ${pin.path}`);
    const hash = await hashBundleFile(abi, file, loaded =>
      progress?.({ stage: 'verify', file: pin.path, loaded, total: file.size }));
    if (hash !== pin.sha256) throw new Error(`Integrity check failed: ${pin.path}`);
    verified.set(pin.path, hash);
  }
  return verified;
}
