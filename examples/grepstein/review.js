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

function reviewLocation(evidence, item) {
  const detail = item.detail;
  const raster = evidence.width && evidence.height ? ` on ${evidence.width}×${evidence.height}` : "";
  const location = `box [${item.box.join(", ")}] in image pixels${raster}`;
  const render = detail?.dpi ? ` · ${detail.width}×${detail.height} at ${detail.dpi} dpi` : "";
  const angle = detail?.rotation_ccw ? ` · rotated ${detail.rotation_ccw}° counterclockwise` : "";
  const barcode = detail?.code128 ? ` · Code 128 ${detail.code128} (${detail.corroborated ? "matches reading" : "verify separately"})` : "";
  return location + render + angle + barcode + (evidence.incomplete ? " · recovery interrupted after this observation" : "");
}

function reviewControls(side, original, page, version, pipeline, expectedGeneration) {
  const endpoint = original.replace(/^\/original\?/, "/api/reviews?") + "&page=" + page;
  const token = document.createElement("input"), message = document.createElement("p");
  token.type = "password";
  token.autocomplete = "off";
  token.placeholder = "Reviewer token";
  token.setAttribute("aria-label", "Reviewer token");
  const editor = document.createElement("div");
  function button(parent, label, run, field) {
    const control = document.createElement("button");
    control.type = "button";
    control.textContent = label;
    control.onclick = async () => {
      if (control.disabled || field?.readOnly) return;
      control.disabled = true;
      if (field) field.readOnly = true;
      try { await run(); } catch (err) { message.textContent = err.message; }
      finally {
        control.disabled = false;
        if (field) field.readOnly = false;
      }
    };
    parent.append(control);
    return control;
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
  if (!expectedGeneration) button(side, "Load review", async () => {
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
  const candidates = globalThis.grepsteinReviewGenerations || [];
  let loadID = 0;
  for (const name of candidates) {
    if (pipeline && pipeline !== name) continue;
    const suffix = "&pipeline=" + encodeURIComponent(name);
    button(side, "Review full " + name + " transcript", async () => {
      const id = ++loadID;
      verification.replaceChildren();
      message.textContent = "Loading the published transcript…";
      const {data} = await request(suffix);
      if (id !== loadID) return;
      if (data.version !== version) throw new Error("Source changed. Search again.");
      const failure = data.repair_required;
      if (expectedGeneration && (failure?.generation || data.verification?.generation) !== expectedGeneration)
        throw Error("The candidate generation changed. Generate a fresh review queue.");
      const evidenceMatch = (failure?.review_evidence || data.comparison?.review_evidence)?.v1_match;
      const matchNote = {
        exact: "The alternate reading matches v1 exactly. Check it against the original before publishing.",
        grid_only: "The grid cells match v1. The heading differs. Check the heading, surrounding marks and original page.",
        grid_and_heading: "The grid and heading match v1. Check all positions, extra PDF text and visible marks against the original."
      }[evidenceMatch];
      if (matchNote) {
        const note = document.createElement("p");
        note.textContent = matchNote;
        verification.append(note);
      }
      if (failure && !failure.binding) {
        const repair = data.repair_required;
        const failedPages = repair.failed_pages || [];
        message.textContent = "Read only. " +
          (repair.rejected_refresh ? "The refresh failed. This is the last published generation. " : "") +
          (failedPages.length ? "Repair OCR on original pages " + failedPages.join(", ") +
            " and reload before correcting or verifying this record." :
            "Resolve the failed refresh and reload before reviewing this record.");
        const reading = (label, value) => {
          const title = document.createElement("strong"), content = document.createElement("pre");
          title.textContent = label;
          content.style.whiteSpace = "pre-wrap";
          content.textContent = value;
          verification.append(title, content);
        };
        reading(name + " · page " + page + " · generation " + repair.generation, repair.text);
        for (const item of repair.review_evidence?.candidates || []) {
          reading("Unverified OCR suggestion · " + reviewLocation(repair.review_evidence, item), item.text);
        }
        reading("Compare with v1", data.comparison.v1);
        reading("Compare with v2", data.comparison.v2);
        return;
      }
      const receipt = failure?.binding || data.verification, head = data.decision;
      if (failure) {
        if (receipt.reason !== "failed_ocr" || receipt.original_page !== page ||
            !failure.failed_pages.includes(page) || receipt.generation !== failure.generation)
          throw Error("Failure changed. Reload the page.");
        data.text = failure.text;
      }
      if (!receipt || !data.text) throw new Error("Source changed. Search again.");
      const info = document.createElement("p"), text = document.createElement("pre");
      info.textContent = name + " · page " + page + " · generation " + receipt.generation + " · " +
        (receipt.reason === "review_state" ? "Check the earlier review against the current transcript" : receipt.reason) +
        (data.verified ? " · Verified by " + head.reviewer : data.correction_displaced ? " · Previous correction displaced" : head.action === "correct" ? " · Correction by " + head.reviewer + " awaits verification" : head.event ? " · Previous verification revoked or stale" : " · Unverified");
      text.style.whiteSpace = "pre-wrap";
      text.textContent = data.text;
      verification.append(info, text);
      if (data.ai_decision) {
        const decision = data.ai_decision;
        const status = document.createElement("p");
        status.textContent = data.ai_verified ?
          "AI review by " + decision.reviewer + " · Human verification pending. Qualification requires explicit trust in this reviewer." :
          decision.action === "revoke_ai" ? "AI review revoked by " + decision.reviewer : "Previous AI review no longer applies.";
        verification.append(status);
        if (data.ai_verified) button(verification, "Revoke AI review", async () => {
          if (id !== loadID) return;
          if (changed()) throw Error("Publish or discard your edits before revoking the AI decision.");
          if (!confirm("Revoke the AI decision for this publication? A human can still verify it.")) return;
          const result = await request(suffix, {action:"revoke_ai", version, row_version:data.row_version,
            previous:head.event, previous_ai:decision.event, verification:receipt});
          if (id !== loadID) return;
          verification.replaceChildren();
          token.value = "";
          message.textContent = result.repair ? "Contact the operator for repair." : result.pending ?
            "Revocation committed. Visibility pending." : "AI review revoked. Reload to continue.";
        });
      }
      if (failure) {
        const notice = document.createElement("p");
        notice.textContent = (failure.rejected_refresh ? "The refresh failed. You are reviewing the last published generation. " : "") +
          (failure.solid_panel ? "The renderer found a solid panel above a footer. " : "") +
          "OCR failed. Check the whole original, including margins, against both readings. Keep all visible text. Never infer what was hidden.";
        verification.append(notice);
        for (const item of failure.review_evidence?.candidates || []) {
          const suggestion = document.createElement("pre");
          suggestion.textContent = "Unverified suggestion · " + reviewLocation(failure.review_evidence, item) + "\n" + item.text;
          verification.append(suggestion);
        }
      }
      if (data.advisor_model && !data.verified) {
        const note = document.createElement("pre");
        note.style.whiteSpace = "pre-wrap";
        let comparing = false;
        const compare = async (image) => {
          if (id !== loadID || comparing) return;
          if (image && !confirm("Send this original page image and all three transcripts to " + data.advisor_model + " for an unverified checklist?")) return;
          comparing = true;
          note.textContent = "Comparing transcripts…";
          try {
            const {data: advice} = await request(suffix, {action:"advise", advisor:data.advisor_model, advisor_page_sha256:image || undefined, version,
              row_version:data.row_version, previous:head.event, verification:receipt});
            if (id !== loadID) return;
            if (advice.model !== data.advisor_model || !advice.advice || (advice.advisor_page_sha256 || "") !== image ||
                advice.verification?.manifest_sha256 !== receipt.manifest_sha256 ||
                advice.verification?.text_sha256 !== receipt.text_sha256) {
              throw new Error("Transcript changed. Reload before comparing.");
            }
            note.textContent = "Unverified AI checklist · " + advice.model + "\n" + advice.advice;
          } catch (err) {
            if (id === loadID) note.textContent = err.message;
          }
          finally { comparing = false; }
        };
        button(verification, "Compare three transcripts with " + data.advisor_model, () => compare(""));
        if (data.advisor_page_sha256)
          button(verification, "Include page image with transcripts", () => compare(data.advisor_page_sha256));
        note.textContent = "The transcript comparison sends text only. Check every suggestion against the original.";
        verification.append(note);
      }
      const help = document.createElement("p");
      help.textContent = data.comparison ?
        "Check the entire page against the original and both frozen readings. Correct missing text before verifying. Keep redactions intact." :
        "Compare the entire transcript against the original, including every label and table cell. If anything is missing or wrong, leave it unverified. Publishing fragments alone cannot fix the indexed text.";
      verification.append(help);
      message.textContent = "";
      let edit, original, publish;
      const changed = () => edit && edit.value !== original;
      if (receipt.reason === "unverified_text_layer") {
        help.textContent = "This scan contains an invisible text layer. Compare dates, addresses and identifiers with the visible page. Keep all redactions intact.";
      }
      if (receipt.reason === "footer_only") {
        help.textContent += " Only the footer was found. Check the whole image for signs, labels and handwriting. If the footer is the only readable text, a matching footer is a complete transcript. Keep photo descriptions separate.";
      }
      const detection = data.comparison?.detection;
      if (receipt.reason === "footer_only" && detection) {
        const hint = document.createElement("details"), summary = document.createElement("summary");
        summary.textContent = detection.above_footer ?
          "Check possible text above the bottom margin (" + detection.above_footer + ")" :
          "Detections are confined to the bottom margin";
        hint.open = detection.above_footer > 0;
        const note = document.createElement("p");
        note.textContent = "Check the entire page. Detection can miss text or mistake shapes for words.";
        const source = document.createElement("small");
        source.textContent = detection.detector + " · " + detection.width + " × " + detection.height + " pixels from top left";
        hint.append(summary, note, source);
        for (const box of detection.boxes || []) {
          const location = document.createElement("div");
          location.textContent = "Check box [" + box.map(Math.round).join(", ") + "]";
          hint.append(location);
        }
        if (detection.above_footer > (detection.boxes || []).length) {
          const limit = document.createElement("small");
          limit.textContent = "Showing the first " + detection.boxes.length + " locations.";
          hint.append(limit);
        }
        verification.append(hint);
      }
      if (receipt.change === "literal_comparison_unsupported") {
        help.textContent += " Automatic comparison could not interpret this page. Read both transcripts in full, even if the text looks identical.";
      }
      if (data.comparison) {
        const evidence = data.comparison.review_evidence;
        const displaced = data.comparison.retained_literal;
        for (const [label, content] of [
          ...(displaced ? [["Displaced reading", displaced.candidate_text]] : []),
          ...(evidence?.candidates || []).map(item => {
            return [`Alternate reading · verify against the original · ${reviewLocation(evidence, item)}`, item.text];
          })
        ]) {
          const hint = document.createElement("details"), summary = document.createElement("summary"), value = document.createElement("pre");
          summary.textContent = label;
          value.style.whiteSpace = "pre-wrap";
          value.textContent = content;
          hint.append(summary, value);
          verification.append(hint);
        }
        const readings = document.createElement("div");
        readings.style.display = "grid";
        readings.style.gridTemplateColumns = "repeat(auto-fit, minmax(min(100%, 18rem), 1fr))";
        readings.style.gap = "1rem";
        verification.append(readings);
        for (const generation of ["v1", "v2"]) {
          const witness = document.createElement("details"), summary = document.createElement("summary"), value = document.createElement("pre");
          summary.textContent = "Compare with " + generation;
          value.style.whiteSpace = "pre-wrap";
          value.textContent = data.comparison[generation];
          witness.open = !!receipt.change;
          witness.append(summary);
          const diff = data.differences?.[generation];
          if (diff) {
            const details = document.createElement("pre");
            details.style.whiteSpace = "pre-wrap";
            const lines = ["Frozen reading → current transcript. Check both against the original."];
            if (diff.heading_layout) lines.push("The same words appear in a different layout. Check headings and empty cells against the original.");
            const render = v => v == null ? "(absent)" : JSON.stringify(v);
            for (const c of diff.changes || []) {
              lines.push(c.location + "   " + render(c.before) + " → " + render(c.after));
            }
            if (diff.unsupported || diff.truncated) lines.push("Partial comparison. Inspect the complete readings below.");
            else if (!diff.changes?.length) lines.push("Identical transcripts. Both may contain OCR errors.");
            details.textContent = lines.join("\n");
            witness.append(details);
          }
          witness.append(value);
          witness.style.minWidth = "0";
          witness.style.overflowWrap = "anywhere";
          readings.append(witness);
        }
        if (data.correction_displaced) {
          const warning = document.createElement("p"), prior = document.createElement("pre");
          warning.textContent = "The current generation does not contain the previous correction. Compare it with the original before editing or verifying.";
          prior.style.whiteSpace = "pre-wrap";
          prior.textContent = head.transcript;
          verification.append(warning, prior);
        }
        if (data.publication_pending) {
          message.textContent = "Correction queued for indexing. Reload after the generation changes.";
          return;
        }
        const inherited = data.comparison?.inherited_failed_pages;
        if (inherited?.length) {
          const note = document.createElement("p");
          note.textContent = "OCR failed in both versions on original pages " + inherited.join(", ") +
            ". You can verify this page independently. Transcript edits require repairing those pages first.";
          verification.append(note);
        }
        if (!data.verified && !inherited?.length) {
          edit = document.createElement("textarea");
          edit.setAttribute("aria-label", "Complete literal page correction");
          edit.value = data.text;
          // Textareas normalize line endings on assignment.
          original = edit.value;
          edit.rows = 12;
          verification.append(edit);
          // Only an attributable full-page suggestion can fill a page.
          // Crops remain visible as evidence above. This is a local edit.
          const frame = failure ? failure.review_evidence : data.comparison.review_evidence;
          const item = frame?.candidates?.length === 1 ? frame.candidates[0] : null;
          const corroborated = frame?.v1_match === "exact" && item?.text === data.comparison.v1;
          const projected = frame?.v1_match === "grid_and_heading" && !!frame.draft;
          const draftText = projected ? frame.draft : item?.text;
          if (frame?.whole_page && !corroborated && !projected) {
            const hint = document.createElement("p");
            hint.textContent = "Comparison only. The alternate reading lacks a verified match to v1. Check the original before editing.";
            verification.append(hint);
          }
          if ((corroborated || projected) && frame?.draftable === true && frame.whole_page === true && !item?.detail && item?.box?.length === 4 && item.box[0] === 0 && item.box[1] === 0 &&
              frame.width > 0 && frame.height > 0 && item.box[2] === frame.width && item.box[3] === frame.height &&
              draftText !== data.text) {
            button(verification, "Use full-page suggestion as draft", () => {
              if (id !== loadID) return;
              const differs = draftText !== data.comparison.v1 || draftText !== data.comparison.v2;
              if ((changed() || differs) && !confirm(
                (changed() ? "Replace your unsaved edits? " : "") +
                (frame.draft ? "This draft leaves synthetic attachment cells empty. Check the complete reading and any appended PDF text. " : "") +
                (differs ? "This suggestion differs from an earlier transcript. It may add commentary or guess obscured text. " : "") +
                "Load it as an unverified draft for comparison with the original?")) return;
              edit.value = draftText;
              edit.oninput();
              message.textContent = "Draft only. Check every word, table cell and page identifier against the original before publishing.";
            });
          }
          publish = button(verification, "Publish corrected transcript", async () => {
            if (id !== loadID) return;
            if (!changed()) throw Error("Edit the transcript before publishing.");
            if (!confirm("Replace this entire page in the candidate search index? Keep the page stamp and redactions. Verify the indexed result separately.")) return;
            const {repair} = await request(suffix, {action:"correct", ...(failure ? {disposition:"corrected"} : {}), transcript:edit.value, version,
              row_version:data.row_version, previous:head.event, verification:receipt});
            if (id !== loadID) return;
            verification.replaceChildren();
            token.value = "";
            message.textContent = repair ? "Correction committed. Contact the operator for repair." :
              "Correction saved. Reload after indexing and verify the new transcript against the original.";
          }, edit);
          publish.disabled = true;
          edit.oninput = () => { publish.disabled = !changed(); };
          if (data.comparison.missing_fragment) {
            message.textContent = "Include all published fragments before verifying.";
            return;
          }
        }
      }
      if (failure) {
        const help = document.createElement("p");
        help.textContent = "If the transcript includes every visible word, choose complete for a fully legible page or indicate what hides the rest. Leave uncertain pages unresolved. Repair other failed pages in this window before verifying.";
        verification.append(help);
        const retain = ["complete", "redacted", "obscured"].map(disposition =>
          button(verification, "Keep visible text · " + disposition, async () => {
            if (id !== loadID || changed()) throw Error("Discard edits before keeping the existing text.");
            const check = disposition === "complete"
              ? "Have you inspected the entire original and confirmed that the transcript is complete, with no hidden or uncertain text?"
              : "Have you checked every visible word and confirmed the rest of this page is " + disposition + "?";
            if (!confirm(check + " This republishes the current text for separate verification.")) return;
            const result = await request(suffix, {action:"correct", disposition, transcript:data.text, version,
              row_version:data.row_version, previous:head.event, verification:receipt});
            if (id !== loadID) return;
            verification.replaceChildren();
            token.value = "";
            message.textContent = result.repair ? "Decision committed. Contact the operator for repair." :
              "Visible text retained. Reload after indexing and verify the new generation separately.";
          }, edit));
        edit.oninput = () => {
          publish.disabled = !changed();
          for (const control of retain) control.disabled = changed();
        };
        return;
      }
      const verify = button(verification, data.verified ? "Revoke verification" : "I verified the entire transcript", async () => {
        if (id !== loadID) return;
        if (changed()) throw Error("Publish or discard your edits before verifying the indexed transcript.");
        if (data.correction_displaced && !confirm("Verify the current transcript without the previous correction? Check every changed line against the original first.")) return;
        if (!data.verified && receipt.change && !confirm("Have you checked both frozen readings and the current transcript against the entire original, including possible omissions and table cells?")) return;
        const {pending, repair} = await request(suffix, {...(data.correction_displaced ? {acknowledge_displaced:true} : {}), ...(!data.verified && receipt.change ? {acknowledge_difference:true} : {}), action:data.verified ? "revoke" : "verify",
          version, row_version:data.row_version, previous:head.event, verification:receipt});
        if (id !== loadID) return;
        verification.replaceChildren();
        token.value = "";
        message.textContent = repair ? "Decision committed. Contact the operator for repair." : pending ?
          "Decision committed. Visibility pending." : data.verified ? "Verification revoked." : "Transcript verified. Qualification still checks for lost evidence.";
      }, edit);
      if (edit) edit.oninput = () => {
        publish.disabled = !changed();
        verify.disabled = changed();
        message.textContent = changed() ? "Unsaved edits. Publish the correction and reload before verifying." : "";
      };
      message.textContent = "";
    });
  }
  side.append(editor, verification, message);
}
