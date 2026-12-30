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

"use strict";
(() => {
  const root = document.querySelector("#operations");
  const node = (parent, tag, text = "") => {
    const el = document.createElement(tag);
    el.textContent = text;
    parent.append(el);
    return el;
  };
  const label = (title, options) => {
    const l = node(root, "label", title + " ");
    const el = node(l, options ? "select" : "input");
    for (const name of options || []) node(el, "option", name);
    return el;
  };
  const generations = globalThis.grepsteinGenerations || ["v1", "v2"];
  const reviewGenerations = generations.filter(name => globalThis.grepsteinReviewGenerations?.includes(name));
  const pipeline = label("Generation", generations);
  const id = label("Document ID");
  let linkedPage;
  const selection = globalThis.grepsteinExactKey ? label("Retry", ["incomplete","needs_review"]) : null;
  const sections = node(root, "div");
  const result = node(root, "section");
  result.setAttribute("aria-live", "polite");
  const cursor = {};
  let busy = false;
  function group(title) {
    const row = node(sections, "details");
    node(row, "summary", title);
    return row;
  }
  function input(row, title) {
    return node(node(row,"label",title+" "), "input");
  }
  function button(row, text, action, write=false, extra=()=>({})) {
    const b = node(row, "button", text);
    b.onclick = async () => {
      if (busy) return;
      const key = action+pipeline.value;
      const cmd = {action, pipeline:pipeline.value, ...(action==="retry" ? {id:id.value,selection:selection.value} : action==="compare" ? {id:id.value} : {}), from:cursor[key]||"", ...extra()};
      if (action === "review-page") {
        if (!reviewGenerations.includes(cmd.pipeline)) {
          updateReviewAvailability();
          pipeline.focus();
          return;
        }
        if (!cmd.id.trim()) {
          result.textContent = "Enter the full Document ID from the review queue.";
          id.focus();
          return;
        }
        if (!/^[1-9][0-9]*$/.test(cmd.page) || !Number.isSafeInteger(Number(cmd.page))) {
          result.textContent = "Enter the original PDF page number, starting at 1. Use the page shown in the review queue.";
          page.focus();
          return;
        }
      }
      if (write && !confirm("Confirm " + text + "? This can incur charges or change serving results.\n"+JSON.stringify(cmd,null,2))) return;
      busy = true;
      b.disabled = true;
      result.textContent = "Loading…";
      try {
        const res = await fetch("/api/operations"+(write?"":"?"+new URLSearchParams(cmd)), {
          method:write?"POST":"GET", redirect:"error", cache:"no-store",
          headers:{"X-Grepstein-Action":"operate","Content-Type":"application/json"},
          body:write?JSON.stringify({...cmd,confirm:action}):undefined
        });
        if (!res.ok) throw Error(await res.text());
        const data = await res.json();
        result.replaceChildren();
        node(result,"h3",text);
        if (data.cursor !== undefined) {
          cursor[key]=data.cursor;
          node(result,"small",data.cursor?"Run again for the next batch.":"End of inventory. Run again to restart.");
        }
        if (action==="review-page") {
          const source = linkedPage && cmd.pipeline === linkedPage.pipeline && cmd.id === linkedPage.id &&
            cmd.page === linkedPage.page ? linkedPage : null;
          if (source && (source.version !== data.version || data.id !== cmd.id || String(data.page) !== cmd.page)) {
            throw Error("The source changed. Generate a fresh review queue.");
          }
          const original = "/original?"+new URLSearchParams({id:data.id,collection:data.collection});
          node(result,"p",data.id + " · " + cmd.pipeline + " · page " + data.page);
          pageReview(result,{pipeline:cmd.pipeline,expectedGeneration:source?.generation,open:true,page:data.page,status:"needs_review",reasons:[],reviewsEnabled:true},
            original,0,"Load the full transcript and check the original.",data.version);
        } else if (action==="discover") {
          const pages = Object.entries(data.counts).reduce((n,[key,count])=>["missing","publication_failed","partial_inventory"].includes(key)?n:n+count,0);
          const recovered = pages ? ((data.counts.recovered||0)*100/pages).toFixed(1)+"% recovered" : "No page data";
          node(result,"p",data.records+" records in this batch · "+pages+" pages · "+recovered);
          node(result,"p",Object.entries(data.counts).map(([k,n])=>n+" "+k).join(" · "));
          node(result,"p","This batch shows failures first, then disputed readings, unverified text layers and footer-only pages.");
          const filters = new Map();
          const filter = node(result,"select");
          filter.setAttribute("aria-label","Filter this batch by reason");
          node(filter,"option","All flagged pages");
          filter.onchange = () => {
            for (const [card,reasons] of filters) card.hidden = filter.selectedIndex > 0 && !reasons.includes(filter.value);
          };
          const seen = new Set();
          for (const entry of data.items) {
            const card = node(result,"article");
            const reasons = [...new Set([entry.status,entry.failed_ocr && "failed_ocr",...(entry.reasons || []),entry.recovery_interruption].filter(Boolean))];
            filters.set(card,reasons);
            for (const reason of reasons) if (!seen.has(reason)) { seen.add(reason); node(filter,"option",reason); }
            node(card,"strong",entry.id);
            if (entry.tasks) node(card,"p",Object.entries(entry.tasks).filter(([,status])=>status).map(([name,status])=>name.replaceAll("_"," ")+" · "+status).join(" / "));
            const open = node(card,"button","Select for comparison");
            open.onclick=()=>{
              id.value=entry.id;
              pipeline.value=cmd.pipeline;
              page.value=entry.page ? String(entry.page) : "";
              updateReviewAvailability();
            };
            if (!entry.page) { node(card,"p",entry.status==="partial_inventory"?"Only the first 100 pages were checked. Run full qualification before promotion.":entry.status==="publication_failed"?"Publication failed. Check repair issues before retrying.":"No units available"); continue; }
            if (entry.reader_model) node(card,"p","Retained reader · "+entry.reader_model);
            if (entry.recovery) {
              const r = entry.recovery;
              node(card,"p",r.route+" · "+r.calls+" calls · "+r.outcome+" · configured model SHA-256 "+r.configured_model_sha256);
            }
            if (entry.recovery_interruption) {
              node(card,"p","Recovery interrupted · "+entry.recovery_interruption+". Check reader readiness and pending work before trying again. A needs_review retry uses the saved page if it is still eligible.");
            }
            if (entry.review_crop) node(card,"pre","Unverified crop · compare with the original before publishing\n"+entry.review_crop);
            const original = "/original?"+new URLSearchParams({id:entry.id,collection:data.collection});
            pageReview(card,{...entry,pipeline:cmd.pipeline,reasons:entry.reasons||[],reviewsEnabled:true},original,0,"Inspect the source before publishing",entry.version);
          }
        } else {
          if (action==="retry") node(result,"p",data.failed?"Retry failed. Inspect the failure below.":data.skipped?"Document did not qualify for this selection.":data.reprocessed?"Retry queued. Compare the generation after processing.":"Document not found.");
          if (data.job_id) job.value=data.job_id;
          if (data.daily_costs) for (const d of data.daily_costs) node(result,"p",d.date+" · "+d.total_requests+" requests · $"+d.total_cost_usd);
          if(data.models) for(const model of data.models) node(result,"p",model.model+" · "+model.request_count+" requests · $"+model.estimated_cost_usd);
          if (action==="compare") {
            for (const generation of generations) {
              const value = data[generation] || {};
              const card = node(result,"article");
              node(card,"strong",generation+" · "+(value.merge_status||"unavailable"));
              if (value.publication) node(card,"p",value.publication==="failed"?"Publication failed. The manifest may describe an older generation.":"Published pages · "+value.publication);
              if (value.generation) node(card,"p","Generation "+value.generation+" · retry "+(value.reprocess?.status||"none"));
              if (value.reprocess?.status==="failed") node(card,"p","Refresh failed ("+(value.reprocess.error_code||"unknown")+"). The previous generation remains available for inspection and correction.");
              if (value.unit_count!==undefined) node(card,"p",value.unit_count+" units · "+(value.ocr_failed_count??"unknown")+" OCR failures");
              if (value.quality_counts) node(card,"p",Object.entries(value.quality_counts).filter(([k])=>k!=="version").map(([k,n])=>n+" "+k).join(" · "));
            }
          }
          if (action==="overview") {
            node(result,"p",data.alias==="unavailable"?"Serving generation unavailable":"Serving "+(data.alias?.index||data.text_index||"document_text"));
            for (const [name,status] of Object.entries(data)) {
              if(!name.startsWith("document_")) continue;
              const queryable = status?.milestones?.queryable?.reached ?? status?.readiness?.queryable ?? status?.queryable;
              const state = status?.readiness?.state || (queryable===true?"queryable":status?.readiness_state==="failed"?"failed":queryable===false?"building":"unknown");
              node(result,"p",name+" · "+state.replaceAll("_"," ")+" · "+(status?.doc_count??"unknown")+" records");
              const pending = status?.readiness?.pending_reasons;
              if (pending?.length) node(result,"p","Waiting for "+pending.map(x=>x.replaceAll("_"," ")).join(", ")+".");
            }
          }
          if (data.events) for(const event of data.events) node(result,"p",[event.at,event.reviewer,event.action,event.id,"page "+event.page,
            event.verification && event.verification.artifact+" generation "+event.verification.generation].filter(Boolean).join(" · "));
          const details=node(result,"details");
          details.open=!["compare","overview","usage","cost","audit"].includes(action);
          node(details,"summary","Response details");
          node(details,"pre",JSON.stringify(data,null,2));
        }
      } catch (err) {result.textContent=err.message;}
      finally {
        busy=false;
        b.disabled=false;
        updateReviewAvailability();
      }
    };
    return b;
  }
  const corpus=group("Corpus and OCR");
  corpus.open=true;
  button(corpus,"Index coverage","overview");
  button(corpus,"Compare document","compare");
  button(corpus,"Find flagged pages","discover");
  const page = input(corpus,"Original page");
  page.type = "number";
  page.min = "1";
  page.step = "1";
  page.placeholder = "Page number";
  id.size = 34;
  id.spellcheck = false;
  const openReview = button(corpus,"Open review page","review-page",false,()=>({id:id.value,page:page.value}));
  const reviewHint = node(corpus,"p");
  reviewHint.id = "review-scope";
  reviewHint.setAttribute("aria-live","polite");
  pipeline.setAttribute("aria-describedby",reviewHint.id);
  openReview.setAttribute("aria-describedby",reviewHint.id);
  function updateReviewAvailability() {
    const supported = reviewGenerations.includes(pipeline.value);
    openReview.disabled = busy || !supported;
    reviewHint.textContent = supported ? "" : reviewGenerations.length ?
      pipeline.value + " is available for comparison. To review a transcript, select the generation from your queue (" + reviewGenerations.join(", ") + ")." :
      "Transcript review is unavailable. Reload the dashboard to check available generations.";
    reviewHint.hidden = supported;
  }
  pipeline.onchange = updateReviewAvailability;
  updateReviewAvailability();
  if (selection) button(corpus,"Retry selected document","retry",true);
  else node(corpus,"p","Single-document retry is disabled on this deployment. You can still open and review pages.");
  button(corpus,"Import progress","imports");
  const backfill=group("Bounded backfill");
  node(backfill,"p","Incomplete documents only. Each advance scans up to 20 documents per shard.");
  const from=input(backfill,"After key"), to=input(backfill,"Through key"), job=input(backfill,"Job ID");
  button(backfill,"Create paused job","start",true,()=>({from:from.value,to:to.value,selection:"incomplete"}));
  for(const action of ["status","advance","cancel"]) button(backfill,action,action,action!=="status",()=>({job:job.value}));
  const jobs=group("Publication and rollback");
  const publication=globalThis.grepsteinPublication || "v2";
  node(jobs,"p","These jobs target the sealed " + publication + " publication. Restore returns the alias from " + publication + " to v1.");
  if (publication==="v3_preserved") node(jobs,"p","Available coverage compares each page with v1. Preserved text can remain flagged. New failures, lost evidence and unresolved corrections block promotion.");
  for(const action of ["attach","validate","promote","restore"]) {
    button(jobs,action,action,true,()=>action==="restore"?{pipeline:"v1",from:publication}:{pipeline:publication});
    button(jobs,action+" history","executions",false,()=>({job:action}));
  }
  const audit=group("Inference and audit");
  button(audit,"Model usage","usage");
  button(audit,"Daily throughput and cost","cost");
  button(audit,"Review events","audit");

  // Only locate a page. Never dispatch an action from a URL. Opening
  // requires a click, and all data still comes from authenticated reads.
  const hash = globalThis.location?.hash || "";
  if (hash.startsWith("#review?")) {
    const params = new URLSearchParams(hash.slice(8));
    const keys = ["pipeline","id","page","version","generation"];
    const invalid = () => { result.textContent = "Invalid or unavailable review link. Generate a fresh review queue."; };
    if (hash.length > 4096 || [...params].length !== keys.length || keys.some(k => params.getAll(k).length !== 1)) return invalid();
    const data = Object.fromEntries(params);
    if (!reviewGenerations.includes(data.pipeline) || !data.id.trim() || data.id === "." || data.id === ".." ||
        data.id.length > 1024 || /[/\\\x00-\x1f\uFFFD]/.test(data.id) ||
        !/^[1-9][0-9]*$/.test(data.page) || !Number.isSafeInteger(Number(data.page)) ||
        !/^[0-9a-f]{64}:[1-9][0-9]{0,19}$/.test(data.version) || !/^[1-9][0-9]{0,19}$/.test(data.generation)) return invalid();
    linkedPage = data;
    pipeline.value = data.pipeline;
    id.value = data.id;
    page.value = data.page;
    updateReviewAvailability();
    result.textContent = "Queue entry for " + data.pipeline + " · generation " + data.generation + ". Choose Open review page to inspect the source.";
  }
})();
