// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  blobReader,
  loadDiarizer,
} from "../../../../zig/pkg/inference/web/runtime/diarization-session.js";

test("unloading during the last tensor read releases the unfinished diarizer", async () => {
  const controller = new AbortController();
  const header = JSON.stringify({
    weight: { dtype: "F32", shape: [1], data_offsets: [0, 4] },
  });
  const prefix = new ArrayBuffer(8);
  new DataView(prefix).setBigUint64(0, BigInt(header.length), true);
  const reader = blobReader(new Blob([prefix, header, new Float32Array([1])]));
  const weights = {
    size: reader.size,
    async read(offset, length) {
      if (offset === reader.size - 4) controller.abort();
      return reader.read(offset, length);
    },
  };
  const calls = [];
  const abi = {
    alloc: () => 1,
    size: (n) => n,
    free() {},
    copyBytesIn() {},
    invoke(name) {
      calls.push(name);
      return 7;
    },
    exports: { diarization_unload: (handle) => calls.push(handle) },
  };
  await assert.rejects(loadDiarizer({ abi, weights, config: {}, signal: controller.signal }), {
    name: "AbortError",
  });
  assert.deepEqual(calls, ["diarization_create", 7]);
});
