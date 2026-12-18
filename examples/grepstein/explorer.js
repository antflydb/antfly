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

const status = document.querySelector("#status"),
  results = document.querySelector("#results");
const collectionPicker = document.querySelector("#collection");
const platform = globalThis.grepsteinPlatform || "";
const admin = globalThis.grepsteinAdmin === true;
const api = path => platform ? platform + "/v1/" + path : "/api/" + path;
const modePicker = document.querySelector("#mode");
modePicker.onchange = () => {
  document.querySelector("#syntax").hidden = modePicker.value !== "text";
};
modePicker.onchange();
let request;
fetch(api("collections")).then(async response => {
  if (!response.ok) throw Error("Collections unavailable");
  const collections = await response.json();
  for (const collection of collections) {
    const option = document.createElement("option");
    option.value = collection.id;
    option.textContent = collection.label;
    collectionPicker.append(option);
    if (!platform && collection.reviews === "enabled") reviewQueue(collection);
  }
}).catch(error => { status.textContent = error.message; });

function unitEvidence(match) {
  const unit = match.hierarchy?.ancestors?.unit || {};
  const document = unit.document || {};
  // Native hierarchy citations carry authoritative provenance beside the
  // projected document; a narrow document projection can omit these fields.
  return { ...document, provenance: { ...document.provenance, ...unit.provenance } };
}
const qualityLabels = {
  unknown: "Quality unknown", accepted: "Accepted", recovered: "Recovered",
  needs_review: "Needs review", unresolved: "Partial OCR", failed: "OCR failed",
};
function pageEvidence(match) {
  const unit = unitEvidence(match);
  const field = k => unit.provenance?.[k] ?? unit["provenance." + k] ?? unit[k];
  const q = field("quality");
  const known = q?.version === 1 && Object.hasOwn(qualityLabels, q.status);
  return {
    status: known ? q.status : "unknown",
    reasons: known && Array.isArray(q.reasons) ? q.reasons.filter(v => typeof v === "string") : [],
    verified: known && q.human_verified === true,
    warning: field("extraction_warning"),
    artifact: match.hierarchy?.ancestors?.unit?.artifact_name,
    box: field("page_bbox"), regions: field("text_regions"),
    page: field("page_number"), model: field("reader_model"), revision: field("reader_revision"),
  };
}
function regionMap(info) {
  const valid = b => Array.isArray(b) && b.length === 4 && b.every(Number.isFinite) && b[0] < b[2] && b[1] < b[3];
  if (!valid(info.box) || !Array.isArray(info.regions) || !info.regions.length) return null;
  const [x, y, right, top] = info.box, width = right - x, height = top - y;
  const map = document.createElement("div"), rotate = document.createElement("button");
  const canvas = document.createElement("div"), label = document.createElement("small");
  label.textContent = "Source coordinates · select a text region";
  rotate.type = "button";
  rotate.textContent = "Rotate map";
  let turns = 0;
  rotate.onclick = () => {
    turns = (turns + 1) % 4;
    canvas.style.transform = "rotate(" + turns * 90 + "deg)";
  };
  Object.assign(canvas.style, { position: "relative", width: "50%", margin: "25% auto",
    border: "1px solid currentColor", aspectRatio: width + " / " + height });
  for (const [i, region] of info.regions.slice(0, 128).entries()) {
    if (!valid(region?.bbox)) continue;
    const [l, b, r, t] = region.bbox;
    if (l < x || b < y || r > right || t > top) continue;
    const mark = document.createElement("button");
    mark.type = "button";
    mark.title = "Region " + (i + 1) + " · " + region.bbox.join(", ") + " pt";
    mark.setAttribute("aria-label", mark.title);
    Object.assign(mark.style, { position: "absolute", padding: "0", minWidth: "0", minHeight: "0",
      background: "#4194ed44", border: "1px solid #1d65ba",
      left: (l - x) / width * 100 + "%", top: (top - t) / height * 100 + "%",
      width: (r - l) / width * 100 + "%", height: (t - b) / height * 100 + "%" });
    mark.onclick = () => { label.textContent = mark.title; };
    canvas.append(mark);
  }
  if (!canvas.children.length) return null;
  map.append(rotate, label, canvas);
  return map;
}
function pageReview(card, info, url, offset, transcript, version) {
  const badge = document.createElement("strong");
  badge.textContent = [qualityLabels[info.status], ...info.reasons, info.verified ? "Human verified" : "Unverified",
    info.model, info.revision].filter(Boolean).join(" · ");
  card.append(document.createElement("br"), badge);
  if (!Number.isSafeInteger(info.page) || info.page < 1) return;
  const page = info.page + offset;
  const panel = document.createElement("details"), title = document.createElement("summary");
  title.textContent = "Review transcription · page " + page;
  panel.append(title);
  // Never load source PDFs while rendering the search results.
  let lookup;
  panel.ontoggle = () => {
    lookup?.abort();
    panel.replaceChildren(title);
    if (!panel.open) return;
    const compare = document.createElement("div"), frame = document.createElement("iframe");
    compare.style.display = "grid";
    compare.style.gridTemplateColumns = "repeat(auto-fit, minmax(min(100%, 20rem), 1fr))";
    frame.title = "Source page " + page;
    frame.src = url + (version ? "&version=" + encodeURIComponent(version) : "") + "#page=" + page;
    frame.style.width = "100%";
    frame.style.height = "60vh";
    const text = document.createElement("pre");
    text.textContent = transcript;
    text.style.whiteSpace = "pre-wrap";
    const side = document.createElement("div");
    side.append(text);
    if (typeof info.warning === "string" && info.warning.includes("photo_evidence=")) {
      const evidence = document.createElement("pre");
      evidence.style.whiteSpace = "pre-wrap";
      evidence.textContent = "Machine evidence · verify against source\n" + info.warning;
      side.append(evidence);
    }
    if (platform && version) {
      lookup = new AbortController();
      const signal = lookup.signal;
      fetch(url.replace("/v1/original?", "/v1/document?") + "&page=" + page + "&version=" + encodeURIComponent(version), {signal, redirect:"error"})
        .then(r => {if (!r.ok) throw Error(); return r.json();})
        .then(data => {
          if (!signal.aborted && data.correction) {
            const note = document.createElement("pre");
            note.textContent = "Published correction (partial)\n" + data.correction;
            side.append(note);
          }
        }).catch(() => {if (!signal.aborted) side.append("Published corrections unavailable.");});
    }
    const map = regionMap(info);
    if (map) side.append(map);
    if ((!map || admin) && /^[a-f0-9]{64}:[1-9][0-9]*$/.test(version)) {
      if (!platform) lookup = new AbortController();
      const signal = lookup.signal;
      const endpoint = url.replace(platform ? platform+"/v1/original?" : "/original?", api("page-regions")+"?") +
        "&page=" + page + "&version=" + encodeURIComponent(version) +
        (admin && info.pipeline ? "&pipeline=" + encodeURIComponent(info.pipeline) : "") +
        (info.artifact ? "&artifact=" + encodeURIComponent(info.artifact) : "");
      fetch(endpoint, {signal: request && typeof AbortSignal !== "undefined" && AbortSignal.any ? AbortSignal.any([signal, request.signal]) : signal, redirect:"error"})
        .then(response => {
          if (!response.ok) throw new Error("Unavailable");
          return response.json();
        }).then(data => {
          if (!signal.aborted && admin && data.text) text.textContent = data.text;
          const overlay = !map && regionMap(data);
          if (!signal.aborted && overlay) side.append(overlay);
        }).catch(error => {
          if (error.name !== "AbortError") side.append("Region map unavailable. Refresh the search to retry.");
        });
    }
    if (!platform && version && info.reviewsEnabled) reviewControls(side, url, page, version);
    compare.append(frame, side);
    panel.append(compare);
  };
  card.append(panel);
}
function resultQualityFilter(rows) {
  if (!rows.length) return;
  const picker = document.createElement("select");
  picker.setAttribute("aria-label", "Filter OCR quality in returned PDF results");
  const filters = new Map([["all", () => true], ["Human verified", p => p.verified], ["Unverified", p => !p.verified]]);
  for (const [status, label] of Object.entries(qualityLabels)) filters.set(label, p => p.status === status);
  for (const { pages } of rows) for (const p of pages) for (const reason of p.reasons) {
    filters.set("Reason · " + reason, p => p.reasons.includes(reason));
  }
  for (const [label, pass] of filters) {
    let docs = 0, count = 0;
    for (const row of rows) {
      const matched = row.pages.filter(pass);
      if (matched.length) docs++;
      count += new Set(matched.map(p => p.page).filter(Number.isSafeInteger)).size;
    }
    const option = document.createElement("option");
    option.value = label;
    option.textContent = (label === "all" ? "Returned PDFs" : label) + " · " + docs + " records · " + count + " cited pages";
    picker.append(option);
  }
  picker.onchange = () => {
    for (const row of rows) row.card.hidden = !row.pages.some(filters.get(picker.value));
  };
  if (results.prepend) results.prepend(picker);
  else results.append(picker);
}
function timestamp(evidence, field) {
  const canonical = field.replace("_ms", "_time_ms");
  const value = evidence.provenance?.[canonical] ?? evidence.provenance?.[field] ?? evidence["provenance." + canonical] ?? evidence["provenance." + field];
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value / 1000 : null;
}
function timeLabel(seconds) {
  const whole = Math.floor(seconds);
  return Math.floor(whole / 60) + ":" + String(whole % 60).padStart(2, "0");
}
document.querySelector("#search").onsubmit = async (e) => {
  e.preventDefault();
  if (request) request.abort();
  const current = new AbortController();
  request = current;
  status.textContent = "Searching…";
  results.replaceChildren();
  try {
    let response = await fetch(
      api("search") + "?" +
        new URLSearchParams({
          q: document.querySelector("#query").value,
          ...(platform ? {page:document.querySelector("#page").value} : {}),
          mode: document.querySelector("#mode").value,
          collection: collectionPicker.value,
        }),
      { signal: current.signal },
    );
    if (!response.ok) throw Error(await response.text());
    let data = await response.json();
    if (request !== current) return;
    let groups = data.responses || [data];
    const pdfRows = [];
    let total = 0;
    for (let group of groups) {
      if (group.error) throw Error(group.error);
      for (let hit of group.hits?.hits || group.hits || []) {
        total++;
        let card = document.createElement("article"),
          title = document.createElement("h3");
        title.textContent =
          hit._source?.title || hit.source?.title || hit._id || hit.id;
        card.append(title);
        const collection = group.collection || { id: "pdf", profile: "pdf", label: "PDF records" };
        const mediaURL = (platform ? platform+"/v1/original?" : "/original?") + new URLSearchParams({ id: hit._id || hit.id, collection: collection.id });
        const audioProfile = collection.profile === "transcription";
        const kind = document.createElement("small");
        kind.textContent = collection.label;
        card.append(kind, document.createElement("br"));
        let link = document.createElement("a");
        link.textContent = audioProfile ? "Open original audio" : collection.profile === "images" ? "Open original image" : "Open original PDF";
        const source = hit._source || hit.source || {};
        const pinnedURL = mediaURL + (source.version ? "&version=" + encodeURIComponent(source.version) : "");
        link.href = pinnedURL;
        link.target = "_blank";
        link.rel = "noopener";
        card.append(link);
        let matches = hit.hierarchy?.matches || [];
        let first = matches[0] ? unitEvidence(matches[0]) : {};
        let page =
          first?.provenance?.page_number || first?.["provenance.page_number"];
        if (collection.profile === "pdf" && !page && source.metadata?.page_number) {
          link.href += "#page=" + source.metadata.page_number;
          link.textContent += " · page " + source.metadata.page_number;
        }
        if (collection.profile === "pdf" && page) {
          page += Math.max(1, source.metadata?.page_start || 1) - 1;
          link.href += "#page=" + page;
          link.textContent += " · page " + page;
        }
        let player;
        if (audioProfile) {
          player = document.createElement("audio");
          player.controls = true;
          player.preload = "none";
          player.src = pinnedURL;
          player.setAttribute("aria-label", "Original audio for " + title.textContent);
          card.append(player);
          const firstTime = timestamp(first, "start_ms");
          if (firstTime !== null) link.href += "#t=" + firstTime;
        }
        if (collection.profile === "pdf" && matches.length) pdfRows.push({ card, pages: matches.map(pageEvidence) });
        for (let match of matches) {
          let p = document.createElement("p");
          p.textContent = (match._source || match.source || {}).text || "";
          if (audioProfile) {
            const evidence = unitEvidence(match), start = timestamp(evidence, "start_ms"), end = timestamp(evidence, "end_ms");
            if (start !== null) {
              const seek = document.createElement("button");
              seek.type = "button";
              seek.textContent = "Play " + timeLabel(start) + (end !== null && end >= start ? "–" + timeLabel(end) : "");
              seek.onclick = () => {
                const play = () => { player.currentTime = start; player.play().catch(() => { status.textContent = "Use the audio controls to start playback."; }); };
                if (player.readyState >= 1) play();
                else { player.onloadedmetadata = () => { player.onloadedmetadata = null; play(); }; player.load(); }
              };
              card.append(seek);
            }
          }
          if (collection.profile === "pdf") pageReview(card, {...pageEvidence(match), reviewsEnabled: collection.reviews}, mediaURL,
            Math.max(1, source.metadata?.page_start || 1) - 1, p.textContent, source.version);
          card.append(p);
        }
        let evidence = document.createElement("details"),
          summary = document.createElement("summary"),
          pre = document.createElement("pre");
        summary.textContent = audioProfile ? "Source and timestamp evidence" : collection.profile === "images" ? "Source and image evidence" : "Source and page evidence";
        pre.textContent = JSON.stringify(hit, null, 2);
        evidence.append(summary, pre);
        card.append(evidence);
        results.append(card);
      }
      if (group.graph_results) {
        let graph = document.createElement("details");
        graph.open = true;
        let title = document.createElement("summary");
        title.textContent = "Relationship neighborhoods and paths";
        let pre = document.createElement("pre");
        pre.textContent = JSON.stringify(group.graph_results, null, 2);
        graph.append(title);
        drawGraph(graph, group.graph_results.relations);
        graph.append(pre);
        results.append(graph);
      }
    }
    resultQualityFilter(pdfRows);
    status.textContent =
      total +
      (platform ? " results on this page." : " results. Semantic and graph modes require their enrichment stages to finish.");
  } catch (error) {
    if (request === current && error.name !== "AbortError") status.textContent = error.message;
  }
};

function drawGraph(container, graph) {
  if (graph?.kind !== "nodes") return;
  const ns = "http://www.w3.org/2000/svg",
    svg = document.createElementNS(ns, "svg");
  svg.setAttribute("viewBox", "0 0 900 560");
  svg.style.width = "100%";
  svg.setAttribute("role", "group");
  svg.setAttribute("aria-label", "Extracted relationship neighborhood");
  const nodes = new Map(),
    edges = [],
    identity = (n) => (n.table ? n.table + "/" : "") + n.key;
  for (const node of graph.nodes || []) {
    nodes.set(identity(node), node);
    for (const edge of node.path_edges || []) {
      edges.push(edge);
      for (const endpoint of [edge.from, edge.to])
        if (!nodes.has(identity(endpoint)))
          nodes.set(identity(endpoint), endpoint);
    }
  }
  const positions = new Map();
  let i = 0;
  for (const [key, node] of nodes) {
    const angle = (2 * Math.PI * i++) / nodes.size;
    positions.set(key, {
      x: 450 + 250 * Math.cos(angle),
      y: 280 + 180 * Math.sin(angle),
    });
  }
  for (const edge of edges) {
    const from = positions.get(identity(edge.from)),
      to = positions.get(identity(edge.to));
    if (!from || !to) continue;
    const line = document.createElementNS(ns, "line");
    for (const [name, value] of Object.entries({
      x1: from.x,
      y1: from.y,
      x2: to.x,
      y2: to.y,
      stroke: "#a7bcb2",
    }))
      line.setAttribute(name, value);
    const title = document.createElementNS(ns, "title");
    title.textContent =
      edge.type + " · " + edge.direction + " · weight " + edge.weight;
    line.append(title);
    svg.append(line);
  }
  const evidence = document.createElement("pre");
  evidence.textContent = "Select a node to inspect its evidence.";
  for (const [key, node] of nodes) {
    const point = positions.get(key),
      group = document.createElementNS(ns, "g"),
      circle = document.createElementNS(ns, "circle"),
      label = document.createElementNS(ns, "text");
    circle.setAttribute("cx", point.x);
    circle.setAttribute("cy", point.y);
    circle.setAttribute("r", 8);
    circle.setAttribute("fill", "#28634f");
    label.setAttribute("x", point.x + 12);
    label.setAttribute("y", point.y + 4);
    label.setAttribute("font-size", 11);
    if (nodes.size > 24) label.style.visibility = "hidden";
    const name = node.document?.title || node.document?.name || node.key;
    label.textContent = name.length > 30 ? name.slice(0, 27) + "…" : name;
    group.append(circle, label);
    group.setAttribute("tabindex", "0");
    group.setAttribute("role", "button");
    group.setAttribute("aria-label", "Inspect " + name);
    const select = () => {
      evidence.textContent = JSON.stringify(node, null, 2);
    };
    group.onmouseenter = () => {
      label.style.visibility = "visible";
    };
    group.onmouseleave = () => {
      if (nodes.size > 24) label.style.visibility = "hidden";
    };
    group.onfocus = () => {
      label.style.visibility = "visible";
    };
    group.onblur = () => {
      if (nodes.size > 24) label.style.visibility = "hidden";
    };
    group.onclick = select;
    group.onkeydown = (e) => {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        select();
      }
    };
    svg.append(group);
  }
  container.append(svg, evidence);
}
