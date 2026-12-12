import { describe, expect, it } from "vitest";
import {
  coverageSentence,
  DEFAULT_POLICY_FORM,
  findingsSentence,
  formFromPolicy,
  type PolicyForm,
  type PrivacyStatus,
  policyFromForm,
  privacyErrorMessage,
  privacyFindingsPath,
  privacyStatus,
  protectedSentence,
  raiseCategoryThreshold,
  readFindingFilters,
  readFindingsPage,
  samePolicyForm,
  sampleKeys,
  scanFailures,
  scanSentence,
} from "./privacy";

const ON: PrivacyStatus = {
  configured: true,
  policy: { mode: "redact_for_search_and_ai", fields: ["body", "notes"] },
  coverage: {
    available: true,
    total: 1200,
    current: 1100,
    pending: 90,
    failed: 10,
    with_findings: 3,
    protected_ready: 1100,
    protected_blocked: 100,
    categories: { phone_number: 2, email: 5 },
  },
};

describe("addresses", () => {
  it("keeps the filters and the page in the address", () => {
    expect(privacyFindingsPath("docs")).toBe("/tables/docs/privacy/findings");
    expect(privacyFindingsPath("docs", { document: "a b", category: "email" }, 3)).toBe(
      "/tables/docs/privacy/findings?document=a+b&category=email&page=3"
    );
    const params = new URLSearchParams("document=a&field=+body+&page=2");
    expect(readFindingFilters(params)).toEqual({ document: "a", field: "body", category: "" });
    expect(readFindingsPage(params)).toBe(2);
    expect(readFindingsPage(new URLSearchParams("page=zero"))).toBe(1);
  });
});

describe("how privacy reads", () => {
  it("is Off with no policy, Scanning while a scan is open, and On otherwise", () => {
    expect(privacyStatus({ configured: false }, null).label).toBe("Off");
    expect(privacyStatus({ configured: true }, { phase: "running" }).label).toBe("Scanning");
    expect(privacyStatus({ configured: true }, { phase: "succeeded" }).label).toBe("On");
  });

  it("states coverage, findings and what protected search can use", () => {
    expect(coverageSentence(ON)).toBe("1,100 of 1,200 inspected, 90 pending, 10 failed");
    expect(findingsSentence(ON)).toBe("In 3 documents: Email 5, Phone number 2");
    expect(protectedSentence(ON)).toBe("1,100 ready, 100 held back");
    expect(coverageSentence({ configured: true, coverage: { available: false } })).toBe(
      "Being counted"
    );
    expect(coverageSentence({ configured: false })).toBeNull();
    expect(protectedSentence({ ...ON, policy: { mode: "monitor", fields: ["body"] } })).toBeNull();
  });

  it("states where the last scan is and what it could not inspect", () => {
    const scan = {
      scan_id: "s",
      policy_version: "v",
      phase: "failed" as const,
      scanned: 12,
      reprocessed: 3,
      failed: 1,
      last_error: "model missing",
      failures: [{ key: "a" }],
    };
    expect(scanSentence(scan)).toBe("Failed. 12 examined, 3 scheduled, 1 failed.");
    expect(scanFailures(scan)).toContain("model missing");
    expect(scanFailures(scan)).toContain('"key": "a"');
    expect(scanFailures({ ...scan, last_error: null, failures: [] })).toBeNull();
  });
});

describe("the form of the policy", () => {
  const form: PolicyForm = { ...DEFAULT_POLICY_FORM, fields: "body, , notes" };

  it("makes the policy the API takes", () => {
    expect(policyFromForm(form).policy).toEqual({
      mode: "monitor",
      fields: ["body", "notes"],
      category_groups: ["contact_details", "personal_identifiers", "financial", "credentials"],
      sensitivity: "balanced",
      replacement: "category",
    });
  });

  it("says what is wrong with it", () => {
    expect(policyFromForm({ ...form, fields: " , " }).error).toBe(
      "Enter at least one field to inspect."
    );
    expect(policyFromForm({ ...form, categories: "{" }).error).toBe(
      "The custom categories are not valid JSON."
    );
    expect(policyFromForm({ ...form, producer: "[]" }).error).toBe(
      "The producer is one JSON object."
    );
    expect(policyFromForm({ ...form, groups: [] }).error).toBe(
      "Choose a category group, or add a custom category."
    );
  });

  it("reads the policy the server holds, and knows when the form holds the same one", () => {
    const held = formFromPolicy({
      mode: "monitor",
      fields: ["body"],
      category_groups: ["financial"],
      categories: [],
      producer: null as never,
    });
    expect(held).toMatchObject({ fields: "body", groups: ["financial"], categories: "" });
    expect(samePolicyForm(held, { ...held, fields: " body " })).toBe(true);
    expect(samePolicyForm(held, { ...held, sensitivity: "thorough" })).toBe(false);
    expect(formFromPolicy(undefined)).toEqual(DEFAULT_POLICY_FORM);
  });

  it("raises one category's threshold by a tenth, from its own or the sensitivity's", () => {
    const first = raiseCategoryThreshold(form, "email");
    expect(first?.threshold).toBe(0.6);
    const second = raiseCategoryThreshold(first?.form as PolicyForm, "email");
    expect(second?.threshold).toBe(0.7);
    expect(JSON.parse(second?.form.categories ?? "[]")).toEqual([
      { name: "email", threshold: 0.7 },
    ]);
    expect(raiseCategoryThreshold({ ...form, categories: "{" }, "email")).toBeNull();
  });

  it("reads the sample keys, one to a line", () => {
    expect(sampleKeys(" a \n\nb\na")).toEqual(["a", "b"]);
  });
});

describe("privacyErrorMessage", () => {
  it("chooses a sentence by status and code, and never shows the server's text", () => {
    expect(privacyErrorMessage("load", { status: 403 })).toMatch(/Admin permission/);
    expect(
      privacyErrorMessage("preview", { status: 422, body: { code: "ModelNotFound" } })
    ).toMatch(/does not have the model/);
    expect(privacyErrorMessage("save", { status: 412 })).toMatch(/changed elsewhere/);
    expect(
      privacyErrorMessage("findings", { status: 404, body: { code: "privacy_not_configured" } })
    ).toMatch(/no privacy policy/);
    expect(privacyErrorMessage("scan", new Error("boom"))).toBe(
      "The scan could not be started. Try again in a moment."
    );
  });
});
