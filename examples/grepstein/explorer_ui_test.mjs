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

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

class Element {
  children = [];
  style = {};
  attributes = {};
  textContent = "";
  value = "";
  readyState = 1;
  playCount = 0;
  constructor(tag = "div") { this.tagName = tag; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  setAttribute(key, value) { this.attributes[key] = value; }
  set innerHTML(_) { throw Error("Record content must never become HTML"); }
  play() { this.playCount++; return Promise.resolve(); }
  load() { this.readyState = 1; this.onloadedmetadata?.(); }
}
const flush = () => new Promise(resolve => setImmediate(resolve));
const descendants = node => [node, ...node.children.flatMap(descendants)];
const reply = body => ({ ok: true, json: async () => body });
const collections = [
  { id: "pdf", label: "PDF records", profile: "pdf" },
  { id: "audio", label: "Audio recordings", profile: "transcription" },
];
function hit(title, provenance, metadata = {}) {
  return {
    _id: "source/fixture",
    _source: { title, metadata },
    hierarchy: { matches: provenance.map(p => ({
      _source: { text: "Verbatim <script> transcript evidence" },
      hierarchy: { ancestors: { unit: { document: { provenance: p } } } },
    })) },
  };
}
function fixture(search, globals = {}) {
  const ids = new Map(["status", "results", "collection", "search", "query", "mode", "page", "syntax"].map(id => ["#" + id, new Element()]));
  ids.get("#collection").value = "all";
  ids.get("#mode").value = "text";
  ids.get("#query").value = "records";
  const calls = [];
  const document = { querySelector: s => ids.get(s), createElement: tag => new Element(tag), createElementNS: (_, tag) => new Element(tag) };
  const context = vm.createContext({ ...globals, document, URLSearchParams, AbortSignal, AbortController, fetch: async (url, options) => {
    if (url === "/api/collections" || url === "https://platform.grepstein.io/v1/collections") return reply(collections);
    calls.push({ url, options }); return search(url, options);
  } });
  vm.runInContext(readFileSync(new URL("./explorer.js", import.meta.url), "utf8"), context);
  if (!globals.grepsteinPlatform) vm.runInContext(readFileSync(new URL("./review.js", import.meta.url), "utf8"), context);
  return { ids, calls, submit: () => ids.get("#search").onsubmit({ preventDefault() {} }) };
}
test("PDF and audio retain collection identity, safe text, page and temporal citations", async () => {
  const f = fixture(async () => reply({ responses: [
    { collection: collections[0], hits: { hits: [hit("PDF fixture", [{ page_number: 2 }], { page_start: 10 })] } },
    { collection: collections[1], hits: { hits: [hit("<script>Audio fixture", [{ start_ms: 0, end_ms: 1000 }, { start_ms: 2000, end_ms: 5000 }])] } },
  ] }));
  await flush();
  assert.deepEqual(f.ids.get("#collection").children.map(x => x.textContent), ["PDF records", "Audio recordings"]);
  await f.submit();
  assert.equal(new URL(f.calls[0].url, "https://explorer.test").searchParams.get("collection"), "all");
  const [pdf, audio] = f.ids.get("#results").children;
  const pdfLink = descendants(pdf).find(x => x.tagName === "a");
  assert.match(pdfLink.href, /collection=pdf#page=11$/);
  const audioLink = descendants(audio).find(x => x.tagName === "a");
  assert.match(audioLink.href, /collection=audio#t=0$/);
  const player = descendants(audio).find(x => x.tagName === "audio");
  assert.equal(player.preload, "none");
  assert.equal(player.controls, true);
  assert.match(player.src, /^\/original\?/);
  const buttons = descendants(audio).filter(x => x.tagName === "button");
  assert.equal(buttons[1].textContent, "Play 0:02–0:05");
  buttons[1].onclick();
  assert.equal(player.currentTime, 2);
  assert.equal(player.playCount, 1);
  assert.equal(descendants(audio).find(x => x.tagName === "h3").textContent, "<script>Audio fixture");
  assert.ok(descendants(audio).find(x => x.tagName === "p").textContent.includes("<script>"));
});
test("a stale response cannot replace a newer collection search", async () => {
  const pending = [];
  const f = fixture(() => new Promise(resolve => pending.push(resolve)));
  await flush();
  const old = f.submit(); await flush();
  f.ids.get("#collection").value = "audio";
  const latest = f.submit(); await flush();
  assert.equal(f.calls[0].options.signal.aborted, true);
  assert.equal(new URL(f.calls[1].url, "https://explorer.test").searchParams.get("collection"), "audio");
  const response = title => reply({ responses: [{ collection: collections[1], hits: { hits: [hit(title, [])] } }] });
  pending[1](response("Latest")); await latest;
  pending[0](response("Stale")); await old;
  assert.equal(descendants(f.ids.get("#results")).find(x => x.tagName === "h3").textContent, "Latest");
});

test("native hierarchy provenance supplies audio timing when document projection is empty", async () => {
  const record = hit("Native transcript", [{}]);
  record.hierarchy.matches[0].hierarchy.ancestors.unit = {
    document: { provenance: {} },
    provenance: { start_time_ms: 500, end_time_ms: 1500 },
  };
  const f = fixture(async () => reply({ responses: [{ collection: collections[1], hits: { hits: [record] } }] }));
  await flush();
  await f.submit();
  const card = f.ids.get("#results").children[0];
  const nodes = descendants(card);
  assert.match(nodes.find(x => x.tagName === "a").href, /#t=0\.5$/);
  const player = nodes.find(x => x.tagName === "audio");
  const seek = nodes.find(x => x.tagName === "button");
  seek.onclick();
  assert.equal(player.currentTime, 0.5);
  assert.equal(player.playCount, 1);
});

test("image evidence links retain image semantics without PDF page controls", async () => {
  const imageCollection = { id: "images", label: "Image records", profile: "images" };
  const f = fixture(async () => reply({ responses: [{ collection: imageCollection, hits: { hits: [hit("Image fixture", [{ page_number: 1 }], { page_number: 2 })] } }] }));
  await flush();
  await f.submit();
  const nodes = descendants(f.ids.get("#results").children[0]);
  const link = nodes.find(x => x.tagName === "a");
  assert.equal(link.textContent, "Open original image");
  assert.match(link.href, /collection=images$/);
  assert.equal(nodes.find(x => x.tagName === "summary").textContent, "Source and image evidence");
  assert.equal(nodes.some(x => x.tagName === "audio"), false);
});

test("PDF quality is conservative, filters records and opens only the cited page on demand", async () => {
  const f = fixture(async () => reply({ hits: [
    hit("Photo", [{page_number: 2, page_bbox: [0,0,100,200], text_regions: [{bbox:[10,20,50,60]}], quality: {version: 1, status: "needs_review", reasons: ["footer_only"]}}], {page_start: 4}),
    hit("Legacy", [{page_number: 1, quality: {version: 2, status: "accepted", human_verified: true}}]),
  ] }));
  await flush();
  await f.submit();
  const [photo, legacy, filter] = f.ids.get("#results").children;
  assert.ok(descendants(legacy).some(x => x.textContent === "Quality unknown · Unverified"));
  assert.ok(descendants(photo).some(x => x.textContent.includes("Needs review · footer_only")));
  filter.value = "Reason · footer_only";
  filter.onchange();
  assert.equal(legacy.hidden, true);
  assert.equal(photo.hidden, false);
  assert.ok(!descendants(photo).some(x => x.tagName === "iframe"));
  const panel = descendants(photo).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  assert.match(descendants(panel).find(x => x.tagName === "iframe").src, /#page=5$/);
  const region = descendants(panel).find(x => x.title?.startsWith("Region 1"));
  assert.equal(region.style.left, "10%");
  assert.equal(region.style.top, "70%");
  region.onclick();
  assert.ok(descendants(panel).some(x => x.textContent === region.title));
});

test("review controls bind a decision to its source and never send a reviewer identity", async () => {
  const record = hit("Source", [{page_number:2}], {page_start:5});
  record._source.version = "fixture:1";
  const f = fixture(async (url, options) => {
    if (url.startsWith("/api/search")) return reply({responses:[{
      collection:{...collections[0],reviews:"enabled"}, hits:{hits:[record]}
    }]});
    assert.ok(!url.includes("secret"));
    assert.ok(url.includes("page=6"));
    assert.equal(options.headers["X-Grepstein-Reviewer"], "secret");
    return reply({version:"fixture:1", row_version:"42", decision:{event:"prior", action:"publish"}});
  });
  await flush();
  await f.submit();
  const panel = descendants(f.ids.get("#results")).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  const token = descendants(panel).find(x => x.type === "password");
  token.value = "secret";
  await descendants(panel).find(x => x.textContent === "Load review").onclick();
  const fragments = [{text:"serial",bbox:[0,0,1,1]}];
  descendants(panel).find(x => x.tagName === "textarea").value = JSON.stringify(fragments);
  await descendants(panel).find(x => x.textContent === "Publish fragments").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body),
    {action:"publish",version:"fixture:1",row_version:"42",previous:"prior",fragments});
  assert.equal(token.value, "");
});

test("region requests wait for opening, use original pages and abort on close", async () => {
  const record = hit("Source", [{page_number:2}], {page_start:5});
  record._source.version = "a".repeat(64) + ":1";
  const f = fixture(async url => url.startsWith("/api/search") ?
    reply({hits:[record]}) : reply({box:[0,0,4,4], regions:[{bbox:[1,1,2,2]}]}));
  await flush();
  await f.submit();
  assert.equal(f.calls.length, 1);
  const panel = descendants(f.ids.get("#results")).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  await flush();
  assert.match(f.calls[1].url, /^\/api\/page-regions.*page=6&version=/);
  assert.ok(descendants(panel).some(x => x.title?.startsWith("Region 1")));
  panel.open = false;
  panel.ontoggle();
  assert.ok(f.calls[1].options.signal.aborted);
});

test("web uses platform for search, citations and published corrections only", async () => {
  const base = "https://platform.grepstein.io";
  const record = hit("Source", [{page_number:1}]);
  record._source.version = "a".repeat(64) + ":1";
  const f = fixture(async url => {
    assert.ok(url.startsWith(base + "/v1/"));
    if (url.includes("/search?")) return reply({responses:[{
      collection:{...collections[0],reviews:"enabled"}, hits:{hits:[record]}
    }]});
    return reply(url.includes("/document?") ? {correction:"Published text"} : {});
  }, {grepsteinPlatform:base});
  f.ids.get("#page").value="3";
  await f.submit();
  assert.equal(new URL(f.calls[0].url).searchParams.get("page"), "3");
  const panel = descendants(f.ids.get("#results")).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  await flush();
  assert.ok(descendants(panel).find(x => x.tagName === "iframe").src.startsWith(base + "/v1/original?"));
  assert.ok(descendants(panel).some(x => x.textContent.includes("Published text")));
  assert.equal(f.calls.length,3);
  assert.ok(!descendants(panel).some(x => x.type === "password" || x.textContent === "Load review"));
});

test("admin loads full page transcript and uses IAP without a reviewer token", async () => {
  const record = hit("Source", [{page_number:1}]);
  record._source.version = "a".repeat(64) + ":1";
  const f = fixture(async url => {
    if (url.startsWith("/api/search")) return reply({responses:[{
      collection:{...collections[0],reviews:"enabled"}, hits:{hits:[record]}
    }]});
    if (url.startsWith("/api/page-regions")) return reply({text:"Full transcript"});
    return reply({version:record._source.version,row_version:"10"});
  },{grepsteinAdmin:true});
  await f.submit();
  const panel = descendants(f.ids.get("#results")).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  await flush();
  assert.ok(descendants(panel).some(x => x.textContent === "Full transcript"));
  assert.ok(!descendants(panel).some(x => x.type === "password"));
  await descendants(panel).find(x => x.textContent === "Load review").onclick();
  assert.equal(f.calls.at(-1).options.headers["X-Grepstein-Action"],"review");
  assert.equal(f.calls.at(-1).options.headers["X-Grepstein-Reviewer"],undefined);
});

test("admin reports native readiness and confirms the actual job scope", async () => {
  const root = new Element();
  const calls = [];
  const context = vm.createContext({
    document: {querySelector: () => root, createElement: tag => new Element(tag)},
    grepsteinExactKey: true, URLSearchParams, confirm: () => true,
    fetch: async (url, options) => {
      if (options.body) calls.push(JSON.parse(options.body));
      return reply({alias:"unavailable", document_text:{readiness_state:"ready", milestones:{queryable:{reached:true}},doc_count:8},document_text_v2:null});
    }
  });
  vm.runInContext(readFileSync(new URL("./admin.js",import.meta.url),"utf8"),context);
  const find = title => descendants(root).find(el => el.textContent === title);
  await find("Index coverage").onclick();
  assert.ok(find("Serving generation unavailable"));
  assert.ok(find("document_text · queryable · 8 records"));
  find("Retry ").children[0].value="needs_review";
  await find("Create paused job").onclick();
  assert.equal(calls[0].selection,"incomplete");
});

test("admin hides selective retry on older servers", () => {
  const root = new Element();
  const context = vm.createContext({
    document: {querySelector: () => root, createElement: tag => new Element(tag)},
  });
  vm.runInContext(readFileSync(new URL("./admin.js",import.meta.url),"utf8"),context);
  assert.ok(!descendants(root).some(el => el.textContent === "Retry selected document"));
  assert.ok(descendants(root).some(el => el.textContent?.startsWith("Single-document retry is disabled")));
});
