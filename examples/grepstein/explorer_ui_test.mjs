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
  className = "";
  value = "";
  readyState = 1;
  playCount = 0;
  constructor(tag = "div") { this.tagName = tag; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  setAttribute(key, value) { this.attributes[key] = value; }
  set innerHTML(_) { throw Error("Record content must never become HTML"); }
  contains(node) { return descendants(this).includes(node); }
  pause() { this.paused = true; }
  play() { this.playCount++; return Promise.resolve(); }
  load() { this.readyState = 1; this.onloadedmetadata?.(); }
}
const flush = () => new Promise(resolve => setImmediate(resolve));
const descendants = node => typeof node === "string" ? [] : [node, ...node.children.flatMap(descendants)];
// Like the DOM, a node's text is its own text followed by its children's.
const text = node => typeof node === "string" ? node : node.textContent + node.children.map(text).join("");
const named = (root, label) => descendants(root).find(x => x.textContent === label);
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
  const ids = new Map(["status", "results", "collection", "search", "query", "mode", "viewer", "syntax"].map(id => ["#" + id, new Element()]));
  ids.get("#collection").value = "all";
  ids.get("#mode").value = "text";
  ids.get("#query").value = "records";
  const calls = [];
  const document = { querySelector: s => ids.get(s), createElement: tag => new Element(tag), createElementNS: (_, tag) => new Element(tag) };
  const context = vm.createContext({ grepsteinReviewGenerations:["v2","v3","v3_preserved"], ...globals, document, URLSearchParams, AbortSignal, AbortController, fetch: async (url, options) => {
    if (url === "/api/collections" || url === "https://platform.grepstein.io/v1/collections") return reply(collections);
    calls.push({ url, options }); return search(url, options);
  } });
  vm.runInContext(readFileSync(new URL("./explorer.js", import.meta.url), "utf8"), context);
  if (!globals.grepsteinPlatform) vm.runInContext(readFileSync(new URL("./review.js", import.meta.url), "utf8"), context);
  const results = ids.get("#results"), viewer = ids.get("#viewer");
  // Select the nth passage of a result, as a reader would.
  const select = (card = results.children.find(x => x.tagName === "article"), n = 0) => {
    const row = descendants(card).filter(x => x.tagName === "button" && x.className.startsWith("hit"))[n];
    row.onclick();
    return row;
  };
  return { ids, calls, results, viewer, select, context, submit: () => ids.get("#search").onsubmit({ preventDefault() {} }) };
}
test("PDF and audio retain collection identity, safe text, page and temporal citations", async () => {
  const f = fixture(async () => reply({ responses: [
    { collection: collections[0], hits: { hits: [hit("PDF fixture", [{ page_number: 2 }], { page_start: 10, page_end: 20, original_pages: 40 })] } },
    { collection: collections[1], hits: { hits: [hit("<script>Audio fixture", [{ start_ms: 0, end_ms: 1000 }, { start_ms: 2000, end_ms: 5000 }])] } },
  ] }));
  await flush();
  assert.deepEqual(f.ids.get("#collection").children.map(x => x.textContent), ["PDF records", "Audio recordings"]);
  await f.submit();
  assert.equal(new URL(f.calls[0].url, "https://explorer.test").searchParams.get("collection"), "all");
  const [pdf, audio] = f.results.children;
  const pdfLink = descendants(pdf).find(x => x.tagName === "a");
  assert.match(pdfLink.href, /collection=pdf#page=11$/);
  assert.equal(pdfLink.attributes["aria-label"], "Open original PDF, PDF fixture");
  assert.equal(descendants(pdf).find(x => x.tagName === "small").textContent, "pages 10–20 of 40");
  assert.equal(descendants(audio).find(x => x.tagName === "small").textContent, "Audio recordings");
  assert.equal(text(descendants(pdf).find(x => x.className === "where")), "View p. 11");
  const audioLink = descendants(audio).find(x => x.tagName === "a");
  assert.match(audioLink.href, /collection=audio#t=0$/);
  const player = descendants(audio).find(x => x.tagName === "audio");
  assert.equal(player.preload, "none");
  assert.equal(player.controls, true);
  assert.match(player.src, /^\/original\?/);
  const later = f.select(audio, 1);
  assert.equal(text(later.children[0]), "Play 0:02–0:05");
  assert.equal(player.currentTime, 2);
  assert.equal(player.playCount, 1);
  later.onclick();
  assert.equal(player.playCount, 2);
  assert.equal(descendants(audio).find(x => x.tagName === "h3").children[0].textContent, "<script>Audio fixture");
  assert.ok(text(later).includes("<script>"));
  assert.ok(descendants(audio).some(x => x.textContent === "Record details"));
  assert.ok(!descendants(pdf).some(x => x.tagName === "details"));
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
  assert.equal(text(descendants(f.results).find(x => x.tagName === "h3")), "Latest");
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
  const card = f.results.children[0];
  assert.match(descendants(card).find(x => x.tagName === "a").href, /#t=0\.5$/);
  const player = descendants(card).find(x => x.tagName === "audio");
  f.select(card);
  assert.equal(player.currentTime, 0.5);
  assert.equal(player.playCount, 1);
});

test("image evidence links retain image semantics without PDF page controls", async () => {
  const imageCollection = { id: "images", label: "Image records", profile: "images" };
  const f = fixture(async () => reply({ responses: [{ collection: imageCollection, hits: { hits: [hit("Image fixture", [{ page_number: 1 }], { page_number: 2 })] } }] }));
  await flush();
  await f.submit();
  const card = f.results.children[0], nodes = descendants(card);
  const link = nodes.find(x => x.tagName === "a");
  assert.equal(link.attributes["aria-label"], "Open original image, Image fixture");
  assert.match(link.href, /collection=images$/);
  assert.equal(nodes.find(x => x.tagName === "summary").textContent, "Record details");
  assert.equal(nodes.some(x => x.tagName === "audio"), false);
  // An image passage only opens and closes; it has no page to show.
  const row = f.select(card);
  assert.equal(row.attributes["aria-expanded"], "true");
  assert.equal(f.viewer.children.length, 0);
  row.onclick();
  assert.equal(row.attributes["aria-expanded"], "false");
});

test("PDF quality is conservative, filters records and opens only the cited page on demand", async () => {
  const f = fixture(async () => reply({ hits: [
    hit("Photo", [{page_number: 2, page_bbox: [0,0,100,200], text_regions: [{bbox:[10,20,50,60]}], quality: {version: 1, status: "needs_review", reasons: ["footer_only"]}}], {page_start: 4}),
    hit("Legacy", [{page_number: 1, quality: {version: 2, status: "accepted", human_verified: true}}]),
  ] }));
  await flush();
  await f.submit();
  const [filter, photo, legacy] = f.results.children;
  // Readers see a flag only where it informs. The reader keeps the full line.
  assert.ok(!descendants(legacy).some(x => x.tagName === "strong"));
  assert.equal(descendants(photo).find(x => x.tagName === "strong").textContent, "Needs review · footer_only");
  assert.deepEqual(filter.children.map(x => x.textContent), ["All returned PDF records", "Quality unknown · 1 record", "Needs review · 1 record", "Reason · footer_only · 1 record"]);
  filter.value = "Reason · footer_only";
  filter.onchange();
  assert.equal(legacy.hidden, true);
  assert.equal(photo.hidden, false);
  assert.ok(!descendants(f.viewer).some(x => x.tagName === "iframe"));
  f.select(legacy);
  assert.ok(named(f.viewer, "Quality unknown · Unverified"));
  const row = f.select(photo);
  assert.equal(row.className, "hit current");
  assert.equal(f.viewer.className, "open");
  assert.equal(descendants(f.viewer).filter(x => x.tagName === "iframe").length, 1);
  assert.match(descendants(f.viewer).find(x => x.tagName === "iframe").src, /#page=5&navpanes=0&view=FitH$/);
  assert.match(named(f.viewer, "Open in a new tab").href, /#page=5$/);
  const record = fixture(async () => reply({ hits: [Object.assign(hit("Pinned", [{page_number: 1}]), {_source: {title: "Pinned", version: "fixture:1"}})] }));
  await flush();
  await record.submit();
  record.select();
  const citation = named(record.viewer, "Link to this version of the original");
  assert.deepEqual([citation.target, citation.rel], ["_blank", "noopener"]);
  assert.match(citation.href, /version=fixture%3A1$/);
  assert.ok(named(f.viewer, "Needs review · footer_only · Unverified"));
  const region = descendants(f.viewer).find(x => x.title?.startsWith("Region 1"));
  assert.equal(region.style.left, "10%");
  assert.equal(region.style.top, "70%");
  region.onclick();
  assert.ok(descendants(f.viewer).some(x => x.textContent === region.title));
  named(f.viewer, "Close").onclick();
  assert.equal(row.className, "hit");
  assert.equal(f.viewer.className, "");
  assert.ok(!descendants(f.viewer).some(x => x.tagName === "iframe"));
});

test("review controls bind a decision to its source and never send a reviewer identity", async () => {
  let displaced = false, failed = false;
  const record = hit("Source", [{page_number:2}], {page_start:5});
  record._source.version = "fixture:1";
  const f = fixture(async (url, options) => {
    if (url.startsWith("/api/search")) return reply({responses:[{
      collection:{...collections[0],reviews:"enabled"}, hits:{hits:[record]}
    }]});
    assert.ok(!url.includes("secret"));
    assert.ok(url.includes("page=6"));
    assert.equal(options.headers["X-Grepstein-Reviewer"], "secret");
    if (url.includes("&pipeline=v3_preserved") && (failed === "completed" || failed === "description")) return reply({version:"fixture:1",row_version:"49",
      text:"Footer",comparison:{v1:"Prior",v2:"Prior",review_evidence:{draftable:true,v1_match:failed === "completed" ? "grid_and_heading" : "exact",draft:failed === "completed" ? "Sign on wall\nFooter" : undefined,whole_page:true,width:120,height:30,
        candidates:[{box:[0,0,120,30],text:"Unprojected"}]}},
      verification:{generation:"7",reason:"footer_only",change:"literal_regression"},decision:{event:""}});
    if (url.includes("&pipeline=v3_preserved") && failed === "inherited") return reply({version:"fixture:1",row_version:"49",
      text:"Readable", comparison:{inherited_failed_pages:[7], v1:"Prior",v2:"Prior"},
      verification:{generation:"7",change:"both_literal_regression"},decision:{event:""}});
    if (url.includes("&pipeline=v3_preserved") && failed === "target") return reply({version:"fixture:1",row_version:"49",
      repair_required:{generation:"7",rejected_refresh:true,failed_pages:[6],text:"Footer",review_evidence:{draftable:true,v1_match:"exact",whole_page:true,width:120,height:30,candidates:[{box:[0,0,120,30],text:"Recovered row\nFooter"}]},binding:{generation:"7",original_page:6,reason:"failed_ocr"}},
      comparison:{v1:"Recovered row\nFooter",v2:"Earlier"},decision:{event:""}});
    if (url.includes("&pipeline=v3_preserved") && failed) return reply({version:"fixture:1",
      repair_required:{generation:"7",rejected_refresh:failed === "rejected",failed_pages:failed === "rejected" ? null : [7, 10],text:"Sibling reading",review_evidence:{width:120,height:48,candidates:[{text:"<script>unverified",box:[0,0,120,30],detail:{width:300,height:120,dpi:240,rotation_ccw:90}}]}},
      comparison:{v1:"Original",v2:"Earlier reading"}});
    if (url.includes("&pipeline=v3_preserved") && displaced) return reply({version:"fixture:1", row_version:"48", text:"New text", correction_displaced:true,
      comparison:{v1:"First",v2:"Second"}, verification:{generation:"6"},decision:{action:"correct",event:"previous",transcript:"Prior <script> edit"}});
    if (options.body && JSON.parse(options.body).action === "advise") {
      return reply({model:"advisor",advice:"<script>Check the label",verification:{manifest_sha256:"abc",text_sha256:"xyz"}});
    }
    if (url.includes("&pipeline=v3_preserved")) return reply({version:"fixture:1", row_version:"47", text:"Footer", advisor_model:"advisor",
      ai_verified:true, ai_decision:{action:"verify_ai",reviewer:"review-bot",event:"machine"},
      differences:{v2:{changes:[{location:"Table 1 row 2 column 3",before:"<script>",after:null}],truncated:true}},
      comparison:{detection:{detector:"org/reader",width:80,height:100,above_footer:1,boxes:[[1,2,30,40]]},v1:"Original text",v2:"Second reading",retained_literal:{candidate_text:"Displaced text"},
        review_evidence:{incomplete:true,v1_match:"grid_only",width:100,height:220,candidates:[{text:"<script>suggestion",box:[10,20,50,60],detail:{rotation_ccw:90,code128:"123",corroborated:false}}]}}, verification:{generation:"5",manifest_sha256:"abc",text_sha256:"xyz",reason:"footer_only",change:"secondary_literal_regression"},decision:{event:"previous"}});
    if (url.includes("&pipeline=v3")) return reply({version:"fixture:1", row_version:"42", text:"Whole <script> page",
      verification:{generation:"9007199254740993",reason:"partial_review"}, decision:{event:""}});
    return reply({version:"fixture:1", row_version:"42", decision:{event:"prior", action:"publish"}});
  });
  await flush();
  await f.submit();
  f.select();
  const token = descendants(f.viewer).find(x => x.type === "password");
  token.value = "secret";
  await named(f.viewer, "Load review").onclick();
  const reviewButton = label => descendants(f.viewer).find(el => el.textContent === label);
  await reviewButton("Review full v3 transcript").onclick();
  assert.ok(reviewButton("Whole <script> page"));
  await reviewButton("I verified the entire transcript").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body), {action:"verify",version:"fixture:1",row_version:"42",
    previous:"",verification:{generation:"9007199254740993",reason:"partial_review"}});
  assert.equal(token.value, "");
  token.value = "secret";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(descendants(f.viewer).some(el => el.textContent?.includes("AI review by review-bot")));
  f.context.confirm = () => true;
  assert.ok(reviewButton("I verified the entire transcript"));
  assert.equal(reviewButton("Revoke verification"), undefined);
  await reviewButton("Revoke AI review").onclick();
  const revokeAI = JSON.parse(f.calls.at(-1).options.body);
  assert.equal(revokeAI.action, "revoke_ai");
  assert.equal(revokeAI.previous_ai, "machine");
  assert.equal(revokeAI.previous, "previous");
  assert.equal(revokeAI.verification.manifest_sha256, "abc");
  token.value = "secret";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(reviewButton("Original text"));
  assert.ok(reviewButton("Check box [1, 2, 30, 40]"));
  assert.ok(reviewButton("Second reading"));
  assert.ok(reviewButton("Displaced text"));
  assert.equal(reviewButton("Use full-page suggestion as draft"), undefined);
  assert.ok(reviewButton("<script>suggestion"));
  assert.ok(reviewButton("The grid cells match v1. The heading differs. Check the heading, surrounding marks and original page."));
  assert.ok(descendants(f.viewer).some(el => el.textContent?.includes("rotated 90° counterclockwise · Code 128 123 (verify separately) · recovery interrupted after this observation")));
  const compare = reviewButton("Compare three transcripts with advisor");
  await compare.onclick();
  const advisory = JSON.parse(f.calls.at(-1).options.body);
  assert.equal(advisory.action, "advise");
  assert.equal(advisory.advisor, "advisor");
  assert.equal(advisory.transcript, undefined);
  assert.ok(reviewButton("Unverified AI checklist · advisor\n<script>Check the label"));
  assert.match(text(f.viewer), /Keep photo descriptions separate/);
  assert.ok(descendants(f.viewer).some(el => el.textContent?.includes('Table 1 row 2 column 3   "<script>" → (absent)') && el.textContent.includes("Partial comparison")));
  const field = descendants(f.viewer).find(el => el.tagName === "textarea" && el.value === "Footer");
  const verify = reviewButton("I verified the entire transcript");
  const publish = reviewButton("Publish corrected transcript");
  assert.equal(publish.disabled, true);
  field.value = "Corrected page\nFooter";
  field.oninput();
  assert.equal(verify.disabled, true);
  assert.equal(publish.disabled, false);
  const before = f.calls.length;
  f.context.confirm = () => true;
  await verify.onclick();
  assert.equal(f.calls.length, before);
  field.value = "Footer";
  field.oninput();
  assert.equal(verify.disabled, false);
  field.value = "Corrected page\nFooter";
  field.oninput();
  f.context.confirm = () => false;
  await reviewButton("Publish corrected transcript").onclick();
  assert.equal(f.calls.length, before);
  f.context.confirm = () => true;
  await reviewButton("Publish corrected transcript").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body), {action:"correct",transcript:field.value,version:"fixture:1",row_version:"47",
    previous:"previous",verification:{generation:"5",manifest_sha256:"abc",text_sha256:"xyz",reason:"footer_only",change:"secondary_literal_regression"}});
  displaced = true;
  token.value = "secret";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(reviewButton("Prior <script> edit"));
  const previewCalls = f.calls.length;
  f.context.confirm = () => false;
  await reviewButton("I verified the entire transcript").onclick();
  assert.equal(f.calls.length, previewCalls);
  f.context.confirm = () => true;
  await reviewButton("I verified the entire transcript").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body), {action:"verify",acknowledge_displaced:true,version:"fixture:1",
    row_version:"48",previous:"previous",verification:{generation:"6"}});
  assert.equal(token.value, "");
  token.value = "secret";
  failed = true;
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(reviewButton("Sibling reading"));
  assert.ok(reviewButton("<script>unverified"));
  assert.ok(descendants(f.viewer).some(el => el.textContent?.includes("on 120×48 · 300×120 at 240 dpi · rotated 90° counterclockwise")));
  assert.ok(reviewButton("Original"));
  assert.ok(reviewButton("Earlier reading"));
  assert.ok(reviewButton("Read only. Repair OCR on original pages 7, 10 and reload before correcting or verifying this record."));
  assert.equal(reviewButton("Publish corrected transcript"), undefined);
  assert.equal(reviewButton("I verified the entire transcript"), undefined);
  failed = "rejected";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(reviewButton("Read only. The refresh failed. This is the last published generation. Resolve the failed refresh and reload before reviewing this record."));
  assert.ok(reviewButton("Sibling reading"));
  assert.equal(reviewButton("Publish corrected transcript"), undefined);
  assert.equal(reviewButton("I verified the entire transcript"), undefined);
  failed = "description";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.equal(reviewButton("Use full-page suggestion as draft"), undefined);
  failed = "completed";
  await reviewButton("Review full v3_preserved transcript").onclick();
  const draftCalls = f.calls.length;
  const draft = descendants(f.viewer).find(el => el.tagName === "textarea" && el.value === "Footer");
  await reviewButton("Use full-page suggestion as draft").onclick();
  assert.equal(draft.value, "Sign on wall\nFooter");
  assert.equal(reviewButton("I verified the entire transcript").disabled, true);
  assert.equal(reviewButton("Publish corrected transcript").disabled, false);
  assert.equal(f.calls.length, draftCalls);
  failed = "inherited";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(reviewButton("I verified the entire transcript"));
  assert.equal(reviewButton("Publish corrected transcript"), undefined);
  assert.equal(reviewButton("Keep visible text · complete"), undefined);
  failed = "target";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(descendants(f.viewer).some(el => el.textContent?.includes("You are reviewing the last published generation.")));
  assert.equal(reviewButton("I verified the entire transcript"), undefined);
  const retain = reviewButton("Keep visible text · obscured");
  const complete = reviewButton("Keep visible text · complete");
  const repair = descendants(f.viewer).find(el => el.tagName === "textarea" && el.value === "Footer");
  const priorCalls = f.calls.length;
  f.context.confirm = message => {
    assert.match(message, /differs from an earlier transcript/);
    return false;
  };
  await reviewButton("Use full-page suggestion as draft").onclick();
  assert.equal(repair.value, "Footer");
  assert.equal(f.calls.length, priorCalls);
  f.context.confirm = () => true;
  await reviewButton("Use full-page suggestion as draft").onclick();
  assert.equal(repair.value, "Recovered row\nFooter");
  assert.equal(f.calls.length, priorCalls);
  assert.equal(reviewButton("Publish corrected transcript").disabled, false);
  repair.value = "Edited";
  repair.oninput();
  assert.equal(retain.disabled, true);
  assert.equal(complete.disabled, true);
  repair.value = "Footer";
  repair.oninput();
  assert.equal(retain.disabled, false);
  assert.equal(complete.disabled, false);
  f.context.confirm = message => {
    assert.match(message, /no hidden or uncertain text/);
    return false;
  };
  await complete.onclick();
  assert.equal(f.calls.length, priorCalls);
  f.context.confirm = () => true;
  await retain.onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body),{action:"correct",disposition:"obscured",transcript:"Footer",
    version:"fixture:1",row_version:"49",previous:"",verification:{generation:"7",original_page:6,reason:"failed_ocr"}});
  token.value = "secret";
  const fragments = [{text:"serial",bbox:[0,0,1,1]}];
  descendants(f.viewer).find(x => x.tagName === "textarea").value = JSON.stringify(fragments);
  await named(f.viewer, "Publish fragments").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body),
    {action:"publish",version:"fixture:1",row_version:"42",previous:"prior",fragments});
  assert.equal(token.value, "");
});

test("region requests wait for selection, use original pages and abort when another passage opens", async () => {
  const record = hit("Source", [{page_number:2}, {page_number:3}], {page_start:5});
  record._source.version = "a".repeat(64) + ":1";
  const f = fixture(async url => url.startsWith("/api/search") ?
    reply({hits:[record]}) : reply({box:[0,0,4,4], regions:[{bbox:[1,1,2,2]}]}));
  await flush();
  await f.submit();
  assert.equal(f.calls.length, 1);
  const first = f.select();
  await flush();
  assert.match(f.calls[1].url, /^\/api\/page-regions.*page=6&version=/);
  assert.ok(descendants(f.viewer).some(x => x.title?.startsWith("Region 1")));
  first.onclick();
  assert.equal(f.calls.length, 2);
  f.select(undefined, 1);
  assert.ok(f.calls[1].options.signal.aborted);
  assert.equal(first.className, "hit");
  assert.match(f.calls[2].url, /page=7&version=/);
  await f.submit();
  assert.ok(f.calls[2].options.signal.aborted);
  assert.equal(f.viewer.className, "");
});

test("review queues still open a page in place and abort on close", async () => {
  const f = fixture(async () => reply({box:[0,0,4,4], regions:[{bbox:[1,1,2,2]}]}));
  await flush();
  const card = new Element("article");
  vm.runInContext("pageReview", f.context)(card, {status:"needs_review", reasons:[], page:3, reviewsEnabled:true}, "/original?id=a&collection=pdf", 0, "Queued", "a".repeat(64) + ":1");
  assert.equal(card.children[0].textContent, "Needs review · Unverified");
  const panel = card.children[1];
  assert.equal(panel.children[0].textContent, "View page 3");
  assert.ok(!panel.open);
  const direct = new Element("article");
  vm.runInContext("pageReview", f.context)(direct, {status:"needs_review", reasons:[], page:3, reviewsEnabled:true, open:true}, "/original?id=a&collection=pdf", 0, "Direct", "a".repeat(64) + ":1");
  assert.equal(direct.children[1].open, true);
  panel.open = true;
  panel.ontoggle();
  await flush();
  assert.match(descendants(panel).find(x => x.tagName === "iframe").src, /#page=3&/);
  assert.ok(named(panel, "Load review"));
  panel.open = false;
  panel.ontoggle();
  assert.ok(f.calls[0].options.signal.aborted);
  assert.equal(panel.children.length, 1);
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
  await flush();
  await f.submit();
  assert.equal(new URL(f.calls[0].url).searchParams.get("page"), "1");
  f.select();
  await flush();
  assert.ok(descendants(f.viewer).find(x => x.tagName === "iframe").src.startsWith(base + "/v1/original?"));
  assert.ok(descendants(f.viewer).some(x => x.textContent.includes("Published text")));
  assert.equal(f.calls.length,3);
  assert.ok(!descendants(f.viewer).some(x => x.type === "password" || x.textContent === "Load review"));
});

test("admin loads full page transcript and uses IAP without a reviewer token", async () => {
  const record = hit("Source", [{page_number:1}]);
  record._source.version = "a".repeat(64) + ":1";
  const f = fixture(async url => {
    if (url.startsWith("/api/search")) return reply({responses:[{
      collection:{...collections[0],reviews:"enabled"}, hits:{hits:[record]}
    }]});
    if (url.startsWith("/api/page-regions")) return reply({text:"Full transcript",
      review_evidence:{width:20,height:30,recovery_reader:"reader",candidates:[{box:[0,0,20,30],text:"Crop"}]}});
    return reply({version:record._source.version,row_version:"10"});
  },{grepsteinAdmin:true});
  await f.submit();
  f.select();
  await flush();
  assert.ok(descendants(f.viewer).some(x => x.textContent === "Full transcript"));
  assert.ok(named(f.viewer, "Crop [0, 0, 20, 30]"));
  assert.equal(named(f.viewer, "Full-page transcription"), undefined);
  assert.ok(!descendants(f.viewer).some(x => x.type === "password"));
  await named(f.viewer, "Load review").onclick();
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

test("admin explains preflight interruptions without a receipt", async () => {
  const root = new Element();
  const context = vm.createContext({
    document: {querySelector: () => root, createElement: tag => new Element(tag)},
    grepsteinExactKey: true, URLSearchParams, pageReview: () => {},
    fetch: async () => reply({records:1,counts:{needs_review:1},items:[{
      id:"doc:1",page:1,status:"needs_review",reasons:["footer_only"],recovery_interruption:"InferenceCapacityUnavailable"
    }]})
  });
  vm.runInContext(readFileSync(new URL("./admin.js",import.meta.url),"utf8"),context);
  await descendants(root).find(el => el.textContent==="Find flagged pages").onclick();
  assert.match(text(root), /Recovery interrupted · InferenceCapacityUnavailable/);
  assert.match(text(root), /footer_only/);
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

test("a passage opens in steps and marks matched words without making HTML", async () => {
  const record = hit("Long", [{page_number:1}, {page_number:2}, {page_number:3}]);
  const filler = "🦊 Éarlier testimony about schedules and staffing. ".repeat(6);
  const full = filler + "The pilot kept flight logs <b>daily</b> for years.";
  record.hierarchy.matches[0]._source.text = full;
  record.hierarchy.matches[0]._highlights = {text:[{
    text: full.slice(filler.length), offset: Buffer.byteLength(filler),
    spans:[{start:4,end:9}]
  }]};
  const f = fixture(async () => reply({ hits: [record] }));
  f.ids.get("#query").value = '"flight log" OR pilot*';
  await flush();
  await f.submit();
  const [card] = f.results.children;
  const row = descendants(card).find(x => x.className === "hit");
  const quote = row.children[1].children[0];
  assert.equal(quote.className, "quote clamp");
  assert.ok(text(quote).startsWith("… "));
  assert.deepEqual(descendants(quote).filter(x => x.tagName === "mark").map(x => x.textContent), ["pilot"]);
  assert.ok(text(quote).includes("<b>daily</b>"));
  row.onclick();
  assert.equal(quote.className, "quote");
  assert.equal(text(quote), full);
  assert.equal(text(descendants(f.viewer).find(x => x.className === "quote")), full);
  const rest = descendants(card).find(x => x.hidden === true);
  assert.equal(descendants(rest).filter(x => x.tagName === "button").length, 2);
  const more = named(card, "2 more passages");
  more.onclick();
  assert.equal(rest.hidden, false);
  assert.equal(more.textContent, "Fewer passages");
  assert.equal(more.attributes["aria-expanded"], "true");
  assert.ok(!f.results.children.some(x => x.tagName === "select"));
});

test("semantic search leaves passages unmarked", async () => {
  const f = fixture(async () => reply({ hits: [hit("Plain", [{page_number:1}])] }));
  f.ids.get("#mode").value = "semantic";
  f.ids.get("#mode").onchange();
  assert.equal(f.ids.get("#syntax").hidden, true);
  f.ids.get("#query").value = "transcript";
  await flush();
  await f.submit();
  assert.ok(!descendants(f.results).some(x => x.tagName === "mark"));
});

test("the address restores a search and paging keeps it current", async () => {
  const base = "https://platform.grepstein.io";
  const pushed = [];
  const empty = {responses:[{collection:collections[0], hits:{hits:[]}}]};
  const f = fixture(async url => reply(new URL(url).searchParams.get("page") === "4" ? empty :
    {responses:[{collection:collections[0], hits:{hits:[hit("Source", [{page_number:1}])]}}]}), {
    grepsteinPlatform: base,
    location: {search: "?q=ledger&collection=pdf&page=3"},
    history: {pushState: (_, __, address) => pushed.push(address)},
  });
  await flush(); await flush(); await flush();
  const sent = new URL(f.calls[0].url).searchParams;
  assert.deepEqual([sent.get("q"), sent.get("collection"), sent.get("mode"), sent.get("page")], ["ledger", "pdf", "text", "3"]);
  assert.equal(f.ids.get("#syntax").hidden, false);
  assert.deepEqual(pushed, []);
  assert.equal(f.ids.get("#status").textContent, "Page 3 · 1 result.");
  const nav = f.results.children.at(-1);
  assert.deepEqual(nav.children.map(x => x.textContent), ["Previous", "Page 3", "Next"]);
  f.ids.get("#query").value = "unsubmitted";
  f.ids.get("#mode").value = "semantic";
  f.ids.get("#collection").value = "audio";
  await named(nav, "Next").onclick();
  assert.equal(f.ids.get("#query").value, "ledger");
  assert.equal(f.ids.get("#collection").value, "pdf");
  assert.equal(f.ids.get("#mode").value, "text");
  assert.deepEqual(pushed, ["?q=ledger&collection=pdf&page=4"]);
  assert.equal(f.ids.get("#status").textContent, "No more results.");
  assert.deepEqual(f.results.children.at(-1).children.map(x => x.textContent), ["Previous", "Page 4"]);
  await f.submit();
  assert.equal(new URL(f.calls.at(-1).url).searchParams.get("page"), "1");
  assert.equal(pushed.at(-1), "?q=ledger&collection=pdf");
});

test("a failed search clears stale results and reports a busy service plainly", async () => {
  let busy = false;
  const f = fixture(async () => busy ? {ok:false, status:429, text:async () => "Retry shortly"} : reply({ hits: [hit("Source", [])] }));
  await flush();
  await f.submit();
  assert.equal(f.results.children.length, 1);
  busy = true;
  await f.submit();
  assert.equal(f.results.children.length, 0);
  assert.equal(f.ids.get("#status").textContent, "The service is busy. Try again in a moment.");
  assert.equal(f.results.attributes["aria-busy"], "false");
});

test("marks require native evidence and UTF-8 boundaries", async () => {
  const f = fixture(async () => reply({hits:[]}));
  const evidence = vm.runInContext("passageEvidence", f.context);
  assert.equal(evidence("pilot", {}), null);
  const fragment = {offset:0, text:"🦊pilot", spans:[{start:2,end:9}]};
  const match = {_highlights:{text:[fragment]}};
  assert.equal(evidence(fragment.text, match), null);
  fragment.spans[0].start = 4;
  assert.equal(evidence(fragment.text, match).spans[0][0], 2);
});

test("the last page honors the platform continuation even when it has results", async () => {
  const f = fixture(async () => reply({has_more:false, hits:[hit("last", [])]}),
    {grepsteinPlatform:"https://platform.grepstein.io"});
  await flush();
  await f.submit();
  assert.equal(named(f.results, "Next"), undefined);
});

test("returning home invalidates a pending search even if its response ignores abort", async () => {
  let complete, back;
  const f = fixture(() => new Promise(resolve => { complete = resolve; }), {
    location:{search:""}, addEventListener(type, fn) { if (type === "popstate") back = fn; },
  });
  await flush();
  const pending = f.submit();
  back();
  assert.ok(f.calls[0].options.signal.aborted);
  complete(reply({hits:[hit("stale", [])]}));
  await pending;
  assert.equal(f.results.children.length, 0);
  assert.equal(f.results.attributes["aria-busy"], "false");
  assert.equal(f.ids.get("#status").textContent, "");
});

test("collection initialization cannot abort an early submission", async () => {
  const f = fixture(async () => reply({hits:[hit("new", [])]}), {location:{search:"?q=old"}});
  await f.submit();
  await flush();
  assert.equal(f.calls.length, 1);
  assert.equal(f.calls[0].options.signal.aborted, false);
  assert.ok(named(f.results, "new"));
});

test("collapsing or filtering a selected passage closes the reader", async () => {
  const f = fixture(async () => reply({hits:[
    hit("first", [{page_number:1}, {page_number:2}]),
    hit("other", [{page_number:3,quality:{version:1,status:"accepted"}}]),
  ]}));
  await flush();
  await f.submit();
  const [picker, card] = f.results.children;
  const more = named(card, "1 more passage");
  more.onclick();
  f.select(card, 1);
  more.onclick();
  assert.equal(f.viewer.className, "");
  f.select(card);
  picker.value = "Accepted";
  picker.onchange();
  assert.ok(card.hidden);
  assert.equal(f.viewer.className, "");
});

test("switching passages stops audio and invalidates delayed metadata callbacks", async () => {
  const f = fixture(async () => reply({responses:[
    {collection:collections[1],hits:{hits:[hit("audio", [{start_time_ms:500}])]}},
    {collection:collections[0],hits:{hits:[hit("pdf", [{page_number:1}])]}},
  ]}));
  await flush();
  await f.submit();
  const [audio, pdf] = f.results.children;
  const player = descendants(audio).find(x => x.tagName === "audio");
  player.readyState = 0;
  player.load = () => {};
  f.select(audio);
  const late = player.onloadedmetadata;
  f.select(pdf);
  late();
  assert.equal(player.playCount, 0);
  assert.equal(player.paused, true);
});

test("local and admin paging honors submitted search and latest continuation", async () => {
  for (const grepsteinAdmin of [false, true]) {
    const f = fixture(async url => reply({has_more: url.includes("page=1"), hits: [hit("doc", [])]}), {grepsteinAdmin});
    await flush();
    await f.submit();
    f.ids.get("#query").value = "draft";
    await named(f.results, "Next").onclick();
    const sent = new URL(f.calls.at(-1).url, "https://local.test").searchParams;
    assert.equal(sent.get("page"), "2");
    assert.equal(sent.get("q"), "records");
    assert.equal(named(f.results, "Next"), undefined);
    assert.ok(named(f.results, "Previous"));
  }
});

test("public evidence preserves native Unicode byte offsets and verifiable agent citations", async () => {
  const doc = hit("source", [{page_number:2}], {page_start:10});
  doc._source.version="pinned";
  doc.hierarchy.matches[0]._source.text="α flight";
  doc.hierarchy.matches[0]._highlights={text:[{offset:0,text:"α flight",spans:[{start:3,end:9}]}]};
  let copied;
  const f=fixture(async()=>reply({hits:[doc]}),{grepsteinPlatform:"https://platform.grepstein.io",TextEncoder,TextDecoder,navigator:{clipboard:{writeText(value){copied=value;}}}});
  await flush();
  await f.submit();
  assert.equal(descendants(f.results).find(x=>x.tagName==="mark").textContent,"flight");
  await named(f.results,"Copy for agent").onclick();
  assert.ok(copied.includes('"page": 11'));
  assert.ok(copied.includes("version=pinned#page=11"));
});

test("release partitions render a bounded page with navigable checksums", async () => {
  const main = new Element(), notice = new Element();
  const document = {querySelector: id => id === "#research" ? main : notice,
    createElement: tag => Object.assign(new Element(tag), {dataset:{}})};
  const files = Array.from({length: 101}, (_, i) => ({name:"docs-"+i+".parquet", bytes:i, sha256:"digest"+i}));
  const id = "2026-12-18.1";
  const fetch = async url => reply(url.endsWith("/releases.json") ? {latest:id,releases:[id]} :
    {notes:"Snapshot",coverage:{collections:[]},files});
  vm.runInNewContext(readFileSync(new URL("./public.js", import.meta.url),"utf8"),
    {document,location:{pathname:"/datasets"},fetch});
  await flush();
  const panel = main.children.find(n => n.tagName === "details");
  await panel.ontoggle();
  const rows = () => descendants(panel).filter(n => n.tagName === "li");
  const [prev,next] = panel.children.filter(n => n.tagName === "button");
  assert.equal(rows().length,50);
  next.onclick();
  next.onclick();
  assert.equal(rows().length,1);
  assert.match(text(panel),/digest100/);
  assert.equal(next.disabled,true);
  prev.onclick();
  assert.match(text(rows()[0]),/digest50/);
});

test("generated captions identify the source page and stay out of quotation workflows",async()=>{
  const doc=hit("Photograph",[{page_number:2,method:"visual_page_description"}],{page_start:10});
  doc._source.version="pinned";
  let copied;
  const f=fixture(async()=>reply({collection:{id:"visual",profile:"captions"},hits:[doc]}),
    {grepsteinPlatform:"https://platform.grepstein.io",navigator:{clipboard:{writeText(value){copied=value;}}}});
  await flush();
  await f.submit();
  assert.match(text(f.results),/AI-generated description/);
  await named(f.results,"Copy for agent").onclick();
  assert.match(copied,/"generated": true/);
  assert.match(copied,/version=pinned#page=11/);
  assert.match(copied,/visual_page_description/);
});

test("combined results group both citations without changing generated labels", async () => {
  const literal = hit("PDF", [{page_number:2,method:"native"}], {page_start:11});
  const visual = hit("PDF", [{page_number:2,method:"visual_description"}], {page_start:11});
  const f = fixture(async () => reply({responses:[
    {collection:{id:"pdf",profile:"pdf",label:"Text"},hits:{hits:[literal]}},
    {collection:{id:"visual",profile:"captions",label:"Photos"},hits:{hits:[visual]}}
  ],pages:[{page:12,evidence:[{collection:"pdf",hit:0,match:0},{collection:"visual",hit:0,match:0}]}]}));
  await flush();
  await f.submit();
  const section = f.ids.get("#results").children.find(x => x.tagName === "section");
  assert.equal(section.children[0].textContent, "Page 12");
  const cards = section.children.filter(x => x.tagName === "article");
  assert.equal(cards.length, 2);
  assert.deepEqual(cards.map(c => descendants(c).some(x => x.textContent.includes("AI-generated"))), [false,true]);
});

test("coverage warnings survive empty results and identify retained PDF text", async () => {
  let hits = [];
  const f = fixture(async () => reply({responses: [{collection: collections[0], observed_coverage: "partial", hits: {hits}}]}));
  await flush();
  await f.submit();
  assert.match(f.ids.get("#status").textContent, /Some PDF text is missing/);
  hits = [hit("Photo", [{page_number: 1, extraction_status: "failed_ocr", method:"pdf_text"}])];
  await f.submit();
  assert.ok(descendants(f.ids.get("#results")).some(x => x.textContent.includes("Some text could not be transcribed")));
});

test("review form asks for an original page before requesting a document", async () => {
  const root = new Element(), calls = [];
  const context = vm.createContext({
    document: {querySelector: () => root, createElement: tag => new Element(tag)},
    grepsteinGenerations: ["v1","v3_preserved"], grepsteinReviewGenerations:["v3_preserved"], URLSearchParams,
    fetch: async url => { calls.push(url); return reply({id:"doc:1", page:1, collection:"pdf"}); },
    pageReview: (parent, info) => { parent.directReview = info; }
  });
  vm.runInContext(readFileSync(new URL("./admin.js",import.meta.url),"utf8"),context);
  const open = named(root, "Open review page");
  const id = named(root, "Document ID ").children[0];
  const page = named(root, "Original page ").children[0];
  let focused;
  id.focus = () => { focused = id; };
  page.focus = () => { focused = page; };
  const pipeline = named(root,"Generation ").children[0];
  pipeline.value = "v3_preserved";
  pipeline.onchange();
  await open.onclick();
  assert.equal(focused, id);
  id.value = "doc:1";
  for (const invalid of ["", "0", "01", "-1", "1.2", "1e2", "9007199254740992"]) {
    page.value = invalid;
    await open.onclick();
    assert.equal(focused, page);
    assert.match(text(root), /original PDF page number/);
  }
  assert.equal(calls.length, 0);
  page.value = "1";
  await open.onclick();
  assert.equal(calls.length, 1);
  assert.equal(new URL(calls[0],"https://admin.test").searchParams.get("page"), "1");
  assert.ok(descendants(root).some(el => el.directReview?.open && el.directReview.page === 1));
});

test("v1 offers comparison and explains how to review without changing the selected generation", async () => {
  const root = new Element(), calls = [];
  const id = "collection:example.pdf:p0000001";
  let finish;
  const context = vm.createContext({
    document: {querySelector: () => root, createElement: tag => new Element(tag)},
    grepsteinGenerations:["v1","v2","v3_preserved"], grepsteinReviewGenerations:["v2","v3_preserved"], URLSearchParams,
    fetch: async url => {
      const args = new URL(url, "https://admin.test").searchParams;
      calls.push(args);
      if (args.get("action") === "discover") {
        await new Promise(resolve => { finish = resolve; });
        return reply({counts:{needs_review:1},records:1,items:[{id,page:5,status:"needs_review"}]});
      }
      return reply({id, page:5, collection:"pdf"});
    },
    pageReview: () => {}
  });
  vm.runInContext(readFileSync(new URL("./admin.js",import.meta.url),"utf8"),context);
  const pipeline = named(root,"Generation ").children[0], open = named(root,"Open review page");
  const doc = named(root,"Document ID ").children[0], page = named(root,"Original page ").children[0];
  const select = name => { pipeline.value = name; pipeline.onchange(); };
  let focused = false;
  pipeline.focus = () => { focused = true; };
  doc.value = id;
  page.value = "1";
  select("v1");
  assert.equal(open.disabled,true);
  assert.match(text(root),/v1 is available for comparison.*v2, v3_preserved/);
  await open.onclick();
  assert.equal(focused,true);
  assert.equal(calls.length,0);
  await named(root,"Compare document").onclick();
  assert.equal(calls[0].get("pipeline"),"v1");
  assert.equal(open.disabled,true);
  select("v3_preserved");
  assert.equal(open.disabled,false);
  const pending = named(root,"Find flagged pages").onclick();
  select("v1");
  finish();
  await pending;
  assert.equal(open.disabled,true);
  named(root,"Select for comparison").onclick();
  assert.equal(pipeline.value,"v3_preserved");
  assert.equal(page.value,"5");
  assert.equal(open.disabled,false);
  await open.onclick();
  assert.deepEqual(["pipeline","id","page"].map(k=>calls[2].get(k)),["v3_preserved",id,"5"]);
});

test("private queue links select one bound page and cannot dispatch or follow stale generations", async () => {
  const version = "f".repeat(64)+":1", generation = "9223372036854775809";
  const hash = "#review?"+new URLSearchParams({pipeline:"v3_preserved",version,generation,id:"sample:A & B.pdf",page:27});
  function setup(fragment, currentVersion = version) {
    const root = new Element(), calls = [];
    let opened;
    const context = vm.createContext({
      admin:true, location:{hash:fragment}, URLSearchParams,
      document:{querySelector:()=>root, createElement:tag=>new Element(tag)},
      grepsteinGenerations:["v1","v3_preserved"], grepsteinReviewGenerations:["v3_preserved"],
      fetch:async (url, options) => {
        assert.equal(options.method,"GET");
        calls.push(url);
        if (url.startsWith("/api/operations?")) return reply({version:currentVersion,id:"sample:A & B.pdf",page:27,collection:"pdf"});
        return reply({version,repair_required:{generation:"1"}});
      },
      pageReview: (parent, info, url) => {
        opened = info;
        context.reviewControls(parent,url,info.page,version,info.pipeline,info.expectedGeneration);
      }
    });
    for (const file of ["review.js","admin.js"]) vm.runInContext(readFileSync(new URL(file,import.meta.url),"utf8"),context);
    return {root, calls, opened:()=>opened};
  }
  for (const fragment of [hash+"&action=promote",hash+"&id=another",hash.replace("v3_preserved","v1"),hash.replace("page=27","page=0")]) {
    const f=setup(fragment);
    assert.equal(named(f.root,"Document ID ").children[0].value,"");
    assert.equal(f.calls.length,0);
  }
  const stale=setup(hash,version+"2");
  await named(stale.root,"Open review page").onclick();
  assert.equal(stale.opened(),undefined);
  assert.match(text(stale.root),/source changed/);
  const f=setup(hash);
  assert.equal(f.calls.length,0);
  await named(f.root,"Open review page").onclick();
  assert.equal(f.opened().expectedGeneration,generation);
  assert.equal(named(f.root,"Load review"),undefined);
  await named(f.root,"Review full v3_preserved transcript").onclick();
  assert.match(text(f.root),/generation changed/);
  assert.equal(named(f.root,"Publish corrected transcript"),undefined);
  assert.equal(f.calls.length,2);
});
