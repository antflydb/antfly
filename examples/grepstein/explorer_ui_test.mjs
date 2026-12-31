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
function fixture(search) {
  const ids = new Map(["status", "results", "collection", "search", "query", "mode"].map(id => ["#" + id, new Element()]));
  ids.get("#collection").value = "all";
  ids.get("#mode").value = "text";
  ids.get("#query").value = "records";
  const calls = [];
  const document = { querySelector: s => ids.get(s), createElement: tag => new Element(tag), createElementNS: (_, tag) => new Element(tag) };
  const context = vm.createContext({ document, URLSearchParams, AbortSignal, AbortController, fetch: async (url, options) => {
    if (url === "/api/collections") return reply(collections);
    calls.push({ url, options }); return search(url, options);
  } });
  vm.runInContext(readFileSync(new URL("./explorer.js", import.meta.url), "utf8"), context);
  return { ids, calls, context, submit: () => ids.get("#search").onsubmit({ preventDefault() {} }) };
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
  const panel = descendants(f.ids.get("#results")).find(x => x.ontoggle);
  panel.open = true;
  panel.ontoggle();
  const token = descendants(panel).find(x => x.type === "password");
  token.value = "secret";
  await descendants(panel).find(x => x.textContent === "Load review").onclick();
  const reviewButton = label => descendants(panel).find(el => el.textContent === label);
  await reviewButton("Review full v3 transcript").onclick();
  assert.ok(reviewButton("Whole <script> page"));
  await reviewButton("I verified the entire transcript").onclick();
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body), {action:"verify",version:"fixture:1",row_version:"42",
    previous:"",verification:{generation:"9007199254740993",reason:"partial_review"}});
  assert.equal(token.value, "");
  token.value = "secret";
  await reviewButton("Review full v3_preserved transcript").onclick();
  assert.ok(descendants(panel).some(el => el.textContent?.includes("AI review by review-bot")));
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
  const compare = reviewButton("Compare three transcripts with advisor");
  await compare.onclick();
  const advisory = JSON.parse(f.calls.at(-1).options.body);
  assert.equal(advisory.action, "advise");
  assert.equal(advisory.advisor, "advisor");
  assert.equal(advisory.transcript, undefined);
  assert.ok(reviewButton("Unverified AI checklist · advisor\n<script>Check the label"));
  assert.ok(descendants(panel).some(el => el.textContent?.includes('Table 1 row 2 column 3   "<script>" → (absent)') && el.textContent.includes("Partial comparison")));
  assert.ok(reviewButton("Displaced text"));
  assert.equal(reviewButton("Use full-page suggestion as draft"), undefined);
  assert.ok(reviewButton("<script>suggestion"));
  assert.ok(reviewButton("The grid cells match v1. The heading differs. Check the heading, surrounding marks and original page."));
  assert.ok(descendants(panel).some(el => el.textContent?.includes("rotated 90° counterclockwise · Code 128 123 (verify separately) · recovery interrupted after this observation")));
  const field = descendants(panel).find(el => el.tagName === "textarea" && el.value === "Footer");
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
  assert.ok(descendants(panel).some(el => el.textContent?.includes("on 120×48 · 300×120 at 240 dpi · rotated 90° counterclockwise")));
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
  const draft = descendants(panel).find(el => el.tagName === "textarea" && el.value === "Footer");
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
  assert.ok(descendants(panel).some(el => el.textContent?.includes("You are reviewing the last published generation.")));
  assert.equal(reviewButton("I verified the entire transcript"), undefined);
  const retain = reviewButton("Keep visible text · obscured");
  const complete = reviewButton("Keep visible text · complete");
  const repair = descendants(panel).find(el => el.tagName === "textarea" && el.value === "Footer");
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

test("paging keeps the submitted search and renders server UTF-8 spans", async () => {
  const doc = hit("clip", [{start_ms:0}]);
  const match = doc.hierarchy.matches[0];
  match._source.text = "📕 red bird";
  match._highlights = {text:[{text:"red bird", offset:5, spans:[{start:0,end:3}]}]};
  const f = fixture(async url => reply({has_more:url.includes("page=1"),responses:[{collection:collections[1], hits:{hits:[doc]}}]}));
  await flush();
  await f.submit();
  const results = f.ids.get("#results");
  const article = results.children[0];
  const p = article.children.find(el => el.tagName === "p");
  assert.equal(p.children.find(el => el.tagName === "mark").textContent, "red");
  f.ids.get("#query").value = "draft";
  await results.children.find(b=>b.textContent==="Next").onclick();
  assert.equal(f.ids.get("#query").value, "records");
  assert.equal(new URL(f.calls[1].url, "https://example.test").searchParams.get("page"),"2");
  assert.ok(!results.children.some(b=>b.textContent==="Next"));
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
