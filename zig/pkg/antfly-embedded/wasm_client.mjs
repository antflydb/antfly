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

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function parseJsonDocument(jsonDoc) {
    return typeof jsonDoc === "string" ? JSON.parse(jsonDoc) : jsonDoc;
}

function resolvePath(root, path) {
    if (!path || path === "this") return root;
    let value = root;
    for (const part of path.split(".")) {
        if (part.length === 0) return undefined;
        if (value == null || typeof value !== "object") return undefined;
        value = value[part];
    }
    return value;
}

function coerceTemplateValue(value) {
    if (value == null) return "";
    if (typeof value === "string") return value;
    if (typeof value === "number" || typeof value === "boolean") return String(value);
    return JSON.stringify(value);
}

// Extract plain text for embedding templates. The result is text, never browser markup.
function scrubHtml(value) {
    const text = String(value);
    const parts = [];
    const tag = /<\/?([a-z][a-z0-9:-]*)(?=[\s/>])/iy;
    let offset = 0;
    while (offset < text.length) {
        const start = text.indexOf("<", offset);
        if (start < 0) {
            parts.push(text.slice(offset));
            break;
        }
        parts.push(text.slice(offset, start));
        if (text.startsWith("<!--", start)) {
            const end = text.indexOf("-->", start + 4);
            if (end < 0) break;
            offset = end + 3;
            continue;
        }
        tag.lastIndex = start;
        const match = tag.exec(text);
        if (!match) {
            parts.push("<");
            offset = start + 1;
            continue;
        }
        let quote = "";
        offset = tag.lastIndex;
        while (offset < text.length) {
            const ch = text[offset++];
            if (quote) {
                if (ch === quote) quote = "";
            } else if (ch === '"' || ch === "'") {
                quote = ch;
            } else if (ch === ">") break;
        }
        const name = match[1].toLowerCase();
        if (text[start + 1] !== "/" && (name === "script" || name === "style")) {
            const close = name === "script" ? /<\/script\s*>/ig : /<\/style\s*>/ig;
            close.lastIndex = offset;
            if (!close.exec(text)) break;
            offset = close.lastIndex;
        }
    }
    return parts.join("").trim();
}

function parseHelperExpression(expr) {
    const trimmed = expr.trim();
    if (!trimmed) return null;

    const firstSpace = trimmed.indexOf(" ");
    if (firstSpace === -1) {
        return { name: null, args: trimmed };
    }

    const name = trimmed.slice(0, firstSpace);
    const rest = trimmed.slice(firstSpace + 1);
    const hash = {};
    const hashRe = /([A-Za-z_][A-Za-z0-9_]*)=("([^"\\]|\\.)*"|'([^'\\]|\\.)*'|[^\s]+)/g;
    let match;
    while ((match = hashRe.exec(rest)) !== null) {
        const raw = match[2];
        if ((raw.startsWith('"') && raw.endsWith('"')) || (raw.startsWith("'") && raw.endsWith("'"))) {
            hash[match[1]] = raw.slice(1, -1);
        } else {
            hash[match[1]] = { path: raw };
        }
    }

    return { name, rest, hash };
}

function resolveHelperArg(doc, value) {
    if (value && typeof value === "object" && "path" in value) {
        return resolvePath(doc, value.path);
    }
    return value;
}

export function formatDotpromptMediaUrl(url) {
    return `<<<dotprompt:media:url ${url}>>>`;
}

export function createGoParityRemoteTemplateRenderer(handlers = {}) {
    return ({ templateSource, jsonDoc }) => {
        const doc = parseJsonDocument(jsonDoc);
        return String(templateSource).replace(/{{([^}]+)}}/g, (_, rawExpr) => {
            const parsed = parseHelperExpression(rawExpr);
            if (!parsed) return "";

            if (!parsed.name) {
                return coerceTemplateValue(resolvePath(doc, parsed.args));
            }

            if (parsed.name === "scrubHtml") {
                return scrubHtml(coerceTemplateValue(resolvePath(doc, parsed.rest.trim())));
            }

            if (parsed.name === "remoteMedia") {
                if (typeof handlers.remoteMedia !== "function") {
                    throw new Error("remoteMedia handler missing");
                }
                return handlers.remoteMedia({
                    url: coerceTemplateValue(resolveHelperArg(doc, parsed.hash.url)),
                    mode: parsed.hash.mode ? String(resolveHelperArg(doc, parsed.hash.mode)) : "raw",
                    credentials: parsed.hash.credentials ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.credentials)) : "",
                    document: doc,
                });
            }

            if (parsed.name === "remotePDF") {
                if (typeof handlers.remotePDF === "function") {
                    return handlers.remotePDF({
                        url: coerceTemplateValue(resolveHelperArg(doc, parsed.hash.url)),
                        credentials: parsed.hash.credentials ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.credentials)) : "",
                        document: doc,
                    });
                }
                if (typeof handlers.remoteMedia === "function") {
                    return handlers.remoteMedia({
                        url: coerceTemplateValue(resolveHelperArg(doc, parsed.hash.url)),
                        mode: "extract",
                        credentials: parsed.hash.credentials ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.credentials)) : "",
                        document: doc,
                    });
                }
                throw new Error("remotePDF handler missing");
            }

            if (parsed.name === "remoteText") {
                if (typeof handlers.remoteText !== "function") {
                    throw new Error("remoteText handler missing");
                }
                return handlers.remoteText({
                    url: coerceTemplateValue(resolveHelperArg(doc, parsed.hash.url)),
                    credentials: parsed.hash.credentials ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.credentials)) : "",
                    document: doc,
                });
            }

            if (parsed.name === "transcribeAudio") {
                if (typeof handlers.transcribeAudio !== "function") {
                    throw new Error("transcribeAudio handler missing");
                }
                return handlers.transcribeAudio({
                    url: coerceTemplateValue(resolveHelperArg(doc, parsed.hash.url)),
                    credentials: parsed.hash.credentials ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.credentials)) : "",
                    language: parsed.hash.language ? coerceTemplateValue(resolveHelperArg(doc, parsed.hash.language)) : "",
                    document: doc,
                });
            }

            return "";
        });
    };
}

function createHostImports(module, options = {}) {
    let exportsRef = null;

    function requireExports() {
        if (!exportsRef) {
            throw new Error("wasm exports not initialized");
        }
        return exportsRef;
    }

    function readUtf8(ptr, len) {
        const exports = requireExports();
        return textDecoder.decode(new Uint8Array(exports.memory.buffer, Number(ptr), Number(len)));
    }

    function allocUtf8(text) {
        const exports = requireExports();
        const bytes = textEncoder.encode(text);
        const ptr = Number(exports.antfly_embedded_alloc(bytes.length));
        if (ptr === 0 && bytes.length > 0) {
            throw new Error("allocation failed");
        }
        new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
        return { ptr, len: bytes.length };
    }

    function writeU32(ptr, value) {
        const exports = requireExports();
        new DataView(exports.memory.buffer).setUint32(Number(ptr), Number(value), true);
    }

    // WebGPUOps.getImports(memory) needs WASM memory, which isn't available
    // until after instantiation. Use a lazy proxy that defers to exports.memory.
    let webgpuImports;
    if (options.webgpuOps && typeof options.webgpuOps.getImports === "function") {
        const lazyMemory = { get buffer() { return requireExports().memory.buffer; } };
        webgpuImports = { gpu_is_available: () => 0, ...options.webgpuOps.getImports(lazyMemory) };
    } else {
        webgpuImports = { gpu_is_available: () => 0 };
    }

    // Resolve the optional GPU ABI from the module itself. CPU hosts report
    // unavailable; an accidental dispatch must fail rather than corrupt output.
    let incompleteGpu = false;
    for (const entry of WebAssembly.Module.imports(module)) {
        if (entry.module !== "webgpu" || entry.kind !== "function") continue;
        if (typeof webgpuImports[entry.name] === "function") continue;
        incompleteGpu = true;
        webgpuImports[entry.name] = () => {
            throw new Error(`WebGPU operation unavailable: ${entry.name}`);
        };
    }
    if (incompleteGpu) webgpuImports.gpu_is_available = () => 0;

    // Host file system bridge (see wasm_opfs_fs.mjs). Pointers are wasm32
    // numbers; 64-bit offsets and results cross as BigInt.
    const fs = options.fileSystem;
    const noFs = -5n;
    // wasm32 usize arrives as a signed i32: addresses at or above 2 GiB are
    // negative numbers. (wasm64 passes BigInt.)
    const address = (value) => (typeof value === "bigint" ? Number(value) : value >>> 0);
    const bytesAt = (ptr, len) => new Uint8Array(requireExports().memory.buffer, address(ptr), address(len));
    const pathAt = (ptr, len) => textDecoder.decode(bytesAt(ptr, len));
    const fsCall = (fn) => {
        if (!fs) return noFs;
        try {
            return BigInt(fn());
        } catch (error) {
            fs.lastError = error;
            return noFs;
        }
    };
    const fileSystemImports = {
        antfly_host_fs_size: (p, l) => fsCall(() => fs.size(pathAt(p, l))),
        antfly_host_fs_read: (p, l, offset, out, outLen) => fsCall(() => fs.read(pathAt(p, l), Number(offset), bytesAt(out, outLen))),
        antfly_host_fs_write: (p, l, ptr, len, append) => fsCall(() => fs.write(pathAt(p, l), bytesAt(ptr, len), append !== 0)),
        antfly_host_fs_sync: (p, l) => fsCall(() => fs.sync(pathAt(p, l))),
        antfly_host_fs_rename: (op, ol, np, nl) => fsCall(() => fs.rename(pathAt(op, ol), pathAt(np, nl))),
        antfly_host_fs_remove: (p, l, tree) => fsCall(() => fs.remove(pathAt(p, l), tree !== 0)),
        antfly_host_fs_list: (p, l, dirs, out, outLen) =>
            fsCall(() => {
                const joined = textEncoder.encode(fs.list(pathAt(p, l), dirs !== 0).map((name) => name + "\n").join(""));
                if (joined.length <= Number(outLen)) bytesAt(out, joined.length).set(joined);
                return joined.length;
            }),
        antfly_host_fs_now_ns: () => (fs ? BigInt(fs.nowNs()) : BigInt(Date.now()) * 1000000n),
    };

    return {
        imports: {
            env: {
                ...fileSystemImports,
                antfly_platform_random_secure(ptr, len) {
                    const crypto = globalThis.crypto;
                    if (typeof crypto?.getRandomValues !== "function") return 1;
                    try {
                        const offset = typeof ptr === "bigint" ? Number(ptr) : ptr >>> 0;
                        const length = typeof len === "bigint" ? Number(len) : len >>> 0;
                        const buffer = new Uint8Array(requireExports().memory.buffer, offset, length);
                        for (let offset = 0; offset < buffer.length; offset += 65536) {
                            crypto.getRandomValues(buffer.subarray(offset, Math.min(offset + 65536, buffer.length)));
                        }
                        return 0;
                    } catch {
                        return 1;
                    }
                },
                antfly_embedded_host_render_json_to_text(
                    templatePtr,
                    templateLen,
                    jsonPtr,
                    jsonLen,
                    outPtrPtr,
                    outLenPtr,
                ) {
                    const renderer = options.remoteTemplateRenderer;
                    if (typeof renderer !== "function") {
                        return 1;
                    }

                    try {
                        const rendered = renderer({
                            templateSource: readUtf8(templatePtr, templateLen),
                            jsonDoc: readUtf8(jsonPtr, jsonLen),
                        });
                        const { ptr, len } = allocUtf8(String(rendered ?? ""));
                        writeU32(outPtrPtr, ptr);
                        writeU32(outLenPtr, len);
                        return 0;
                    } catch {
                        return 1;
                    }
                },
            },
            webgpu: webgpuImports,
        },
        setExports(exports) {
            exportsRef = exports;
        },
    };
}

export async function instantiateAntflyEmbeddedApiFromUrl(wasmUrl, options = {}) {
    const response = await fetch(wasmUrl);
    if (!response.ok) {
        throw new Error(`failed to fetch wasm: ${response.status} ${response.statusText}`);
    }
    const module = await WebAssembly.compileStreaming(response);
    const host = createHostImports(module, options);
    const instance = await WebAssembly.instantiate(module, host.imports);
    host.setExports(instance.exports);
    return bindAntflyEmbeddedApi(instance.exports);
}

export async function instantiateAntflyEmbeddedApiFromBytes(wasmBytes, options = {}) {
    const module = await WebAssembly.compile(wasmBytes);
    const host = createHostImports(module, options);
    const instance = await WebAssembly.instantiate(module, host.imports);
    host.setExports(instance.exports);
    return bindAntflyEmbeddedApi(instance.exports);
}

export function bindAntflyEmbeddedApi(exports) {
    function searchHits(result) {
        if (Array.isArray(result?.responses) && result.responses.length > 0) {
            if (result.responses[0]?.hits?.hits) {
                return result.responses.flatMap((response) => response.hits?.hits ?? []);
            }
            return result.responses;
        }
        return [];
    }

    function searchTotalHits(result) {
        if (Array.isArray(result?.responses) && result.responses.length > 0) {
            if (result.responses[0]?.hits?.total != null || Array.isArray(result.responses[0]?.hits?.hits)) {
                return result.responses.reduce((sum, response) => {
                    const total = response.hits?.total;
                    const value = typeof total === "number" ? total : total?.value;
                    return sum + (typeof value === "number" ? value : (response.hits?.hits?.length ?? 0));
                }, 0);
            }
            return result.responses.length;
        }
        return 0;
    }

    function toJsonBody(value) {
        return typeof value === "string" ? value : JSON.stringify(value);
    }

    function readUtf8(ptr, len) {
        return textDecoder.decode(new Uint8Array(exports.memory.buffer, Number(ptr), Number(len)));
    }

    function lastMessage() {
        return readUtf8(
            exports.antfly_embedded_last_message_ptr(),
            exports.antfly_embedded_last_message_len(),
        );
    }

    function lastResult() {
        return readUtf8(
            exports.antfly_embedded_last_result_ptr(),
            exports.antfly_embedded_last_result_len(),
        );
    }

    function writeInput(text) {
        const bytes = textEncoder.encode(text);
        const ptr = Number(exports.antfly_embedded_alloc(bytes.length));
        if (ptr === 0 && bytes.length > 0) {
            throw new Error("allocation failed");
        }
        new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
        return { ptr, len: bytes.length };
    }

    function freeInput(input) {
        exports.antfly_embedded_free(input.ptr, input.len);
    }

    function expectOk(status) {
        if (Number(status) !== 0) {
            throw new Error(lastMessage());
        }
    }

    function callJson(fn, body) {
        const input = writeInput(body);
        try {
            expectOk(fn(input.ptr, input.len));
            return lastResult();
        } finally {
            freeInput(input);
        }
    }
    function expectGraphOk(status) {
        if (Number(status) === 0) return;
        let diagnostic;
        try { diagnostic = JSON.parse(lastResult()); } catch { throw new Error(lastMessage()); }
        const error = new Error(diagnostic.message ?? lastMessage());
        error.name = "GraphExecutionError";
        error.diagnostic = diagnostic;
        throw error;
    }

    return {
        exports,
        open() {
            expectOk(exports.antfly_embedded_open_default());
            return lastMessage();
        },
        close() {
            exports.antfly_embedded_close();
            return lastMessage();
        },
        /**
         * Open a database stored in the host file system given to
         * `instantiate*({ fileSystem })` (in browsers, an OPFS pool from
         * wasm_opfs_fs.mjs). `path` is the database's root inside it.
         */
        openFileSystem(path = "/antfly") {
            const input = writeInput(String(path));
            try {
                expectOk(exports.antfly_embedded_open_host_fs(input.ptr, input.len));
                return lastMessage();
            } finally {
                freeInput(input);
            }
        },
        batchJson(body) {
            return callJson(exports.antfly_embedded_batch_json, toJsonBody(body));
        },
        graphCatalogJson(body) {
            const input = writeInput(toJsonBody(body));
            try { expectGraphOk(exports.antfly_embedded_graph_catalog_json(input.ptr, input.len)); return lastResult(); }
            finally { freeInput(input); }
        },
        graphCatalog(body) { return JSON.parse(this.graphCatalogJson(body)); },
        addIndexJson(body) {
            const input = writeInput(toJsonBody(body));
            try { expectGraphOk(exports.antfly_embedded_add_index_json(input.ptr, input.len)); return lastResult(); }
            finally { freeInput(input); }
        },
        addIndex(body) { return JSON.parse(this.addIndexJson(body)); },
        cypherJson(graph, body) {
            const request = typeof body === "string" ? JSON.parse(body) : { ...body };
            if (request.write_request_id == null && globalThis.crypto?.randomUUID) request.write_request_id = globalThis.crypto.randomUUID().replaceAll("-", "");
            const name = writeInput(String(graph));
            const input = writeInput(toJsonBody(request));
            try { expectGraphOk(exports.antfly_embedded_cypher_json(name.ptr, name.len, input.ptr, input.len)); return lastResult(); }
            finally { freeInput(input); freeInput(name); }
        },
        cypher(graph, body) { return JSON.parse(this.cypherJson(graph, body)); },
        graphWriteStatusJson(id) {
            const input = writeInput(String(id));
            try { expectGraphOk(exports.antfly_embedded_graph_write_status_json(input.ptr, input.len)); return lastResult(); }
            finally { freeInput(input); }
        },
        graphWriteStatus(id) { return JSON.parse(this.graphWriteStatusJson(id)); },
        batch(body) {
            return JSON.parse(this.batchJson(body));
        },
        put(key, document) {
            return this.batch({
                inserts: {
                    [key]: document,
                },
            });
        },
        putMany(records) {
            return this.batch({
                inserts: records,
            });
        },
        delete(key) {
            return this.batch({
                deletes: [key],
            });
        },
        deleteMany(keys) {
            return this.batch({
                deletes: keys,
            });
        },
        lookupJson(key, body = "{}") {
            const keyInput = writeInput(key);
            const bodyInput = writeInput(toJsonBody(body));
            try {
                expectOk(exports.antfly_embedded_lookup_json(
                    keyInput.ptr,
                    keyInput.len,
                    bodyInput.ptr,
                    bodyInput.len,
                ));
                return lastResult();
            } finally {
                freeInput(keyInput);
                freeInput(bodyInput);
            }
        },
        lookup(key, body = "{}") {
            return JSON.parse(this.lookupJson(key, body));
        },
        scanJson(body) {
            return callJson(exports.antfly_embedded_scan_json, toJsonBody(body));
        },
        scan(body) {
            return JSON.parse(this.scanJson(body));
        },
        searchJson(body) {
            return callJson(exports.antfly_embedded_search_json, toJsonBody(body));
        },
        search(body) {
            return JSON.parse(this.searchJson(body));
        },
        renderRemoteTemplateJson(templateSource, jsonDoc) {
            const templateInput = writeInput(templateSource);
            const jsonInput = writeInput(typeof jsonDoc === "string" ? jsonDoc : JSON.stringify(jsonDoc));
            try {
                expectOk(exports.antfly_embedded_render_remote_template_json(
                    templateInput.ptr,
                    templateInput.len,
                    jsonInput.ptr,
                    jsonInput.len,
                ));
                return lastResult();
            } finally {
                freeInput(templateInput);
                freeInput(jsonInput);
            }
        },
        renderRemoteTemplate(templateSource, jsonDoc) {
            return this.renderRemoteTemplateJson(templateSource, jsonDoc);
        },
        searchHits(result) {
            return searchHits(result);
        },
        searchTotalHits(result) {
            return searchTotalHits(result);
        },
        searchFirstHit(result) {
            return searchHits(result)[0] ?? null;
        },
        runUntilIdleJson() {
            expectOk(exports.antfly_embedded_run_until_idle_json());
            return lastResult();
        },
        runUntilIdle() {
            return JSON.parse(this.runUntilIdleJson());
        },
        statsJson() {
            expectOk(exports.antfly_embedded_stats_json());
            return lastResult();
        },
        stats() {
            return JSON.parse(this.statsJson());
        },
        pendingWorkStatsJson() {
            expectOk(exports.antfly_embedded_pending_work_stats_json());
            return lastResult();
        },
        pendingWorkStats() {
            return JSON.parse(this.pendingWorkStatsJson());
        },
        capabilitiesJson() {
            expectOk(exports.antfly_embedded_capabilities_json());
            return lastResult();
        },
        capabilities() {
            return JSON.parse(this.capabilitiesJson());
        },
        listIndexesJson() {
            expectOk(exports.antfly_embedded_list_indexes_json());
            return lastResult();
        },
        listIndexes() {
            return JSON.parse(this.listIndexesJson());
        },
        listEnrichmentsJson() {
            expectOk(exports.antfly_embedded_list_enrichments_json());
            return lastResult();
        },
        listEnrichments() {
            return JSON.parse(this.listEnrichmentsJson());
        },

        // --- Antfly Inference model lifecycle (uses the inference exports directly) ---

        loadEmbeddingModel(bytes) {
            const ptr = Number(exports.wasm_alloc(bytes.length));
            if (ptr === 0 && bytes.length > 0) throw new Error("allocation failed");
            new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
            const handle = Number(exports.load_model_gguf(ptr, bytes.length));
            if (handle === 0) throw new Error("load_model_gguf failed");
            return handle;
        },
        loadTokenizer(bytes) {
            const ptr = Number(exports.wasm_alloc(bytes.length));
            if (ptr === 0 && bytes.length > 0) throw new Error("allocation failed");
            new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(
                bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
            );
            const handle = Number(exports.load_tokenizer(ptr, bytes.length));
            if (handle === 0) throw new Error("load_tokenizer failed");
            return handle;
        },

        // --- Bridge configuration ---

        configureLocalEmbedder(modelHandle, tokenizerHandle, maxSeqLen, hiddenSize) {
            expectOk(exports.antfly_configure_local_embedder(modelHandle, tokenizerHandle, maxSeqLen, hiddenSize));
        },
        openWithEmbedder() {
            expectOk(exports.antfly_embedded_open_with_embedder());
            return lastMessage();
        },

        // --- Convenience: all-in-one setup ---

        async setupVectorSearch(modelSource, tokenizerSource, config = {}) {
            const [modelBytes, tokenizerBytes] = await Promise.all([
                modelSource instanceof Uint8Array ? modelSource : fetch(modelSource).then(r => r.arrayBuffer()).then(b => new Uint8Array(b)),
                tokenizerSource instanceof Uint8Array ? tokenizerSource : fetch(tokenizerSource).then(r => r.arrayBuffer()).then(b => new Uint8Array(b)),
            ]);
            const modelHandle = this.loadEmbeddingModel(modelBytes);
            const tokenizerHandle = this.loadTokenizer(tokenizerBytes);
            this.configureLocalEmbedder(modelHandle, tokenizerHandle, config.maxSeqLen || 512, config.hiddenSize || 384);
            this.openWithEmbedder();
            return { modelHandle, tokenizerHandle };
        },
    };
}
