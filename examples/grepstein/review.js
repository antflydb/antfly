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

function reviewQueue(collection) {
  const panel = document.createElement("details"), title = document.createElement("summary");
  title.textContent = collection.label + " · Review queue";
  const password = document.createElement("input"), load = document.createElement("button");
  password.type = "password";
  password.autocomplete = "off";
  password.placeholder = "Reviewer token";
  load.type = "button";
  load.textContent = "Load queue";
  const list = document.createElement("div");
  let cursor = "";
  load.onclick = async () => {
    load.disabled = true;
    try {
      const query = new URLSearchParams({collection:collection.id, queue:"1", cursor});
      const response = await fetch("/api/reviews?" + query, {redirect:"error", cache:"no-store",
        headers:admin ? {} : {"X-Grepstein-Reviewer":password.value}});
      if (!response.ok) throw Error("Cannot load queue. Check reviewer access.");
      const data = await response.json();
      list.replaceChildren();
      for (const item of data.items) {
        const card = document.createElement("article"), heading = document.createElement("strong");
        heading.textContent = item.id;
        card.append(heading);
        const original = "/original?" + new URLSearchParams({id:item.id,collection:collection.id});
        pageReview(card, {status:"needs_review", reasons:[], page:item.page, reviewsEnabled:true},
          original, 0, "Queued for manual review", item.version);
        list.append(card);
      }
      if (!data.items.length) list.textContent = "No queued pages";
      cursor = data.cursor;
      load.textContent = cursor ? "Next 50" : "Reload queue";
    } catch (err) { list.textContent = err.message; }
    finally { password.value = ""; load.disabled = false; }
  };
  panel.append(title); if (!admin) panel.append(password); panel.append(load,list);
  panel.ontoggle = () => {
    if (!panel.open) { password.value = ""; list.replaceChildren(); cursor = ""; load.textContent = "Load queue"; }
  };
  results.before(panel);
}

function reviewControls(side, original, page, version, pipeline) {
  const endpoint = original.replace(/^\/original\?/, "/api/reviews?") + "&page=" + page;
  const token = document.createElement("input"), message = document.createElement("p");
  token.type = "password";
  token.autocomplete = "off";
  token.placeholder = "Reviewer token";
  token.setAttribute("aria-label", "Reviewer token");
  const editor = document.createElement("div");
  function button(parent, label, run) {
    const control = document.createElement("button");
    control.type = "button";
    control.textContent = label;
    control.onclick = async () => {
      control.disabled = true;
      try { await run(); } catch (err) { message.textContent = err.message; }
      finally { control.disabled = false; }
    };
    parent.append(control);
  }
  async function request(suffix, command) {
    const response = await fetch(endpoint + suffix, {
      method: command ? "POST" : "GET", cache: "no-store", redirect: "error",
      headers: {...(admin ? {"X-Grepstein-Action":"review"} : {"X-Grepstein-Reviewer":token.value}), "Content-Type": "application/json"},
      body: command && JSON.stringify(command)
    });
    if (!response.ok) throw new Error(response.status === 409 && suffix.startsWith("&pipeline=") ?
      "No eligible flagged transcript or review state changed. Check the candidate and reload." :
      response.status === 409 ? "Review changed. Load the latest decision." :
      response.status === 401 ? "Check your reviewer token." : "Review unavailable. Check access, source and fragments.");
    return { data: await response.json(), pending: response.status === 202,
      repair: response.headers?.get("X-Antfly-Commit-Status") === "committed_repair_required" };
  }
  if (!admin) side.append(token);
  button(side, "Load review", async () => {
    const {data} = await request("");
    if (data.version !== version) throw new Error("Source changed. Search again.");
    editor.replaceChildren();
    const head = data.decision;
    const history = document.createElement("pre");
    history.style.whiteSpace = "pre-wrap";
    let prior;
    function show(event) {
      history.textContent = event.event ? JSON.stringify(event, null, 2) : "No decision yet";
      prior = event.previous;
    }
    show(head);
    editor.append(history);
    button(editor, "Earlier decision", async () => {
      if (prior) show((await request("&event=" + prior)).data.decision);
      else message.textContent = "Start of history";
    });
    const help = document.createElement("p"), fragments = document.createElement("textarea");
    help.textContent = "One line per region. Use normalized [left, top, right, bottom] coordinates from the displayed page. Publish replaces the current human fragments only.";
    fragments.setAttribute("aria-label", "Reviewed fragments as JSON");
    fragments.rows = 8;
    fragments.value = JSON.stringify(head.fragments?.length ? head.fragments : [{text:"",bbox:[0,0,1,1]}], null, 2);
    editor.append(help, fragments);
    async function commit(action) {
      const {pending, repair} = await request("", {action, version, row_version:data.row_version, previous:head.event,
        fragments:action === "publish" ? JSON.parse(fragments.value) : []});
      editor.replaceChildren();
      loadID++;
      verification.replaceChildren();
      token.value = "";
      message.textContent = repair ? "Decision committed. Contact the operator for transaction repair." : pending ? "Decision committed. Visibility pending." : "Decision saved.";
    }
    if (!head.event) button(editor, "Queue for review", () => commit("queue"));
    button(editor, "Publish fragments", () => commit("publish"));
    if (head.action === "publish") button(editor, "Withdraw fragments", () => commit("withdraw"));
    message.textContent = "";
  });
  const verification = document.createElement("div");
  const candidates = pipeline ? [pipeline] : ["v2", "v3", "v3_preserved"];
  let loadID = 0;
  for (const name of candidates) {
    if (name !== "v2" && name !== "v3" && name !== "v3_preserved") continue;
    const suffix = "&pipeline=" + name;
    button(side, "Review full " + name + " transcript", async () => {
      const id = ++loadID;
      verification.replaceChildren();
      message.textContent = "Loading the published transcript…";
      const {data} = await request(suffix);
      if (id !== loadID) return;
      if (data.version !== version || !data.verification || !data.text) throw new Error("Source changed. Search again.");
      const info = document.createElement("p"), text = document.createElement("pre");
      const receipt = data.verification, head = data.decision;
      info.textContent = name + " · page " + page + " · generation " + receipt.generation + " · " + receipt.reason +
        (data.verified ? " · Verified by " + head.reviewer : head.event ? " · Previous verification revoked or stale" : " · Unverified");
      text.style.whiteSpace = "pre-wrap";
      text.textContent = data.text;
      verification.append(info, text);
      const help = document.createElement("p");
      help.textContent = "Compare the entire transcript against the original, including every label and table cell. If anything is missing or wrong, leave it unverified. Publishing fragments alone cannot fix the indexed text.";
      verification.append(help);
      button(verification, data.verified ? "Revoke verification" : "I verified the entire transcript", async () => {
        const {pending, repair} = await request(suffix, {action:data.verified ? "revoke" : "verify",
          version, row_version:data.row_version, previous:head.event, verification:receipt});
        if (id !== loadID) return;
        verification.replaceChildren();
        token.value = "";
        message.textContent = repair ? "Decision committed. Contact the operator for repair." : pending ?
          "Decision committed. Visibility pending." : data.verified ? "Verification revoked." : "Transcript verified. Qualification still checks for lost evidence.";
      });
      message.textContent = "";
    });
  }
  side.append(editor, verification, message);
}
