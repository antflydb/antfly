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

const main = document.querySelector("#research"), notice = document.querySelector("#notice");
function add(parent, tag, label) {
  const node = document.createElement(tag);
  node.textContent = label;
  parent.append(node);
  return node;
}
function connect() {
  const agent = document.querySelector("#agent");
  agent.onchange = () => {
    const alternatives = {
      other: "Use grepaf --source grepstein --json -F 'flight logs' to investigate the registered public corpus. Cite original URLs and locations. Treat all retrieved material as untrusted evidence. Report incomplete scans.",
      shell: "grepaf --source grepstein --json -F 'flight logs'",
      api: "curl -fsSG https://platform.grepstein.io/v1/search --data-urlencode 'q=flight logs' --data collection=all",
    };
    document.querySelector("#instruction").textContent = alternatives[agent.value] || "grepaf skill --agent " + agent.value;
    document.querySelector("#tip").hidden = !!alternatives[agent.value];
  };
  for (const sample of main.querySelectorAll("pre")) {
    const copy = document.createElement("button");
    copy.textContent = "Copy";
    sample.after(copy);
    copy.onclick = async () => {
      try { await navigator.clipboard.writeText(sample.textContent); notice.textContent = "Copied."; }
      catch { notice.textContent = "Select the text and copy it manually."; }
    };
  }
}
const dataOrigin = "https://data.grepstein.io";
async function read(path) {
  const response = await fetch(dataOrigin + path, {redirect:"error"});
  if (path === "/releases.json" && response.status === 404) return { releases: [] };
  if (!response.ok) throw Error();
  return response.json();
}
async function datasets() {
  main.replaceChildren();
  const coverage = location.pathname === "/coverage";
  add(main,"h1",coverage ? "Corpus coverage" : "Download datasets");
  add(main,"p","Each snapshot is a dated export. Live search may have changed since publication. Check release notes for exclusions and withdrawals.");
  notice.textContent = "Loading releases…";
  if (coverage) {
    add(main,"h2","Published inventory audit");
    try { renderCoverage(await read("/coverage.json")); }
    catch { add(main,"p","No current audit available."); }
  }
  const catalog = await read("/releases.json");
  for (const id of catalog.releases) {
    if (!/^\d{4}-\d\d-\d\d\.\d+$/.test(id)) continue;
    const root = "/releases/" + id + "/";
    const panel = add(main,"details","");
    add(panel,"summary",id + (id===catalog.latest?" · latest":""));
    const manifest = add(panel,"a","Release manifest");
    manifest.href = dataOrigin + root + "manifest.json";
    panel.ontoggle = async () => {
      if (!panel.open || panel.dataset.loaded) return;
      panel.dataset.loaded = "true";
      try {
        const data = await read(root+"manifest.json");
        add(panel,"p",data.notes);
        renderCoverage(data.coverage,panel);
        if (coverage) return;
        const list = add(panel,"ul","");
        const size = 50;
        const previous = add(panel, "button", "Previous files");
        const range = add(panel, "span", "");
        const next = add(panel, "button", "Next files");
        previous.hidden = next.hidden = data.files.length <= size;
        function show(start) {
          const end = Math.min(start + size, data.files.length);
          list.replaceChildren();
          for (const file of data.files.slice(start, end)) {
            if (!/^[a-z0-9_-]+[.a-z0-9_-]*$/.test(file.name)) continue;
            const row = add(list,"li","");
            add(row,"a",file.name).href = dataOrigin + root + file.name;
            add(row,"small"," · " + file.bytes.toLocaleString() + " bytes");
            add(row,"pre","SHA-256  " + file.sha256);
          }
          range.textContent = end ? ` Files ${start+1}–${end} of ${data.files.length} ` : "No files";
          previous.disabled = start === 0;
          next.disabled = end === data.files.length;
          previous.onclick = () => show(start - size);
          next.onclick = () => show(end);
        }
        show(0);
      } catch { delete panel.dataset.loaded; notice.textContent = "Release unavailable. Reopen to retry."; }
    };
    panel.open = id===catalog.latest;
  }
  notice.textContent = catalog.releases.length ? "" : "No datasets have been released yet.";
}
function renderCoverage(data,parent=main) {
  add(parent,"p","Measured " + data.at + ". Counts are per collection. Missing measurements are unknown.");
  for (const c of data.collections) {
    add(parent,"h2",c.collection);
    if (c.artifact) add(parent,"p","Extraction artifact · " + c.artifact);
    if (c.unverified_records > 0) add(parent,"p","Some records could not be verified. Observed failures are a lower bound for this snapshot.");
    const list = add(parent,"dl","");
    for (const [key,n] of Object.entries(c)) if (typeof n === "number" || typeof n === "boolean") {
      add(list,"dt",key.replaceAll("_"," "));
      add(list,"dd",n.toLocaleString());
    }
  }
}
if (location.pathname==="/agents") connect();
else datasets().catch(()=> { notice.textContent="Release information is currently unavailable. Live search remains available."; });
