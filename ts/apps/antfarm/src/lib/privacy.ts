/**
 * How a table's privacy reads on its pages: its addresses, its requests, its
 * status, the form its policy is edited in, and what to say when a request
 * fails. Privacy, Privacy findings and Privacy settings all describe it with
 * what is here.
 */

import {
  formatCount,
  formatDateTime,
  humanize,
  type StatusValue,
} from "@antfly/design-system/console";
import type {
  PrivacyFinding,
  PrivacyFindingsPage,
  PrivacyPolicy,
  PrivacyPreview,
  PrivacyScan,
  PrivacyStatus,
} from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import { type HasPermission, type TablesApi, tableQueryKey } from "@/lib/tables";

export type {
  PrivacyFinding,
  PrivacyFindingsPage,
  PrivacyPolicy,
  PrivacyPreview,
  PrivacyScan,
  PrivacyStatus,
};

/** A table's privacy as the server holds it, with the tag a save must carry. */
export interface Privacy {
  status: PrivacyStatus;
  etag: string | undefined;
}

// Addresses.

export function privacyPath(table: string): string {
  return tablePagePath(table, "privacy");
}

export function privacySettingsPath(table: string): string {
  return tablePagePath(table, "privacySettings");
}

/** What narrows the list of findings. Each is kept in the address. */
export interface FindingFilters {
  document: string;
  field: string;
  category: string;
}

export const NO_FINDING_FILTERS: FindingFilters = { document: "", field: "", category: "" };

/** The filters an address holds. */
export function readFindingFilters(params: URLSearchParams): FindingFilters {
  return {
    document: params.get("document")?.trim() ?? "",
    field: params.get("field")?.trim() ?? "",
    category: params.get("category")?.trim() ?? "",
  };
}

/** The page of findings an address names, starting at 1. */
export function readFindingsPage(params: URLSearchParams): number {
  const page = Number(params.get("page"));
  return Number.isInteger(page) && page > 0 ? page : 1;
}

/** Privacy findings, narrowed by the given filters, at the given page. */
export function privacyFindingsPath(
  table: string,
  filters: Partial<FindingFilters> = {},
  page = 1
): string {
  const params = new URLSearchParams();
  for (const name of ["document", "field", "category"] as const) {
    const value = filters[name]?.trim();
    if (value) params.set(name, value);
  }
  if (page > 1) params.set("page", String(page));
  const path = tablePagePath(table, "privacyFindings");
  const query = params.toString();
  return query ? `${path}?${query}` : path;
}

// Requests.

export function privacyQueryKey(apiUrl: string, table: string) {
  return [...tableQueryKey(apiUrl, table), "privacy"] as const;
}

export function privacyScanQueryKey(apiUrl: string, table: string, scan: string) {
  return [...privacyQueryKey(apiUrl, table), "scan", scan] as const;
}

export function privacyFindingsQueryKey(
  apiUrl: string,
  table: string,
  filters: FindingFilters,
  size: number,
  page: number
) {
  return [
    ...privacyQueryKey(apiUrl, table),
    "findings",
    filters.document,
    filters.field,
    filters.category,
    size,
    page,
  ] as const;
}

/** How many findings one page of the list holds. */
export const FINDINGS_PAGE_SIZE = 50;

/** How many findings the Privacy page shows. One more is asked for, to know whether there are more. */
export const FINDINGS_SHOWN = 10;

export async function getPrivacy(
  api: TablesApi,
  table: string,
  signal?: AbortSignal
): Promise<Privacy> {
  const result = await api.client.privacy.get(table, signal);
  return { status: result.data, etag: result.etag ?? result.data.etag };
}

/** Saves the policy. The tag says which policy was edited, so a change made elsewhere is not lost. */
export async function savePrivacyPolicy(
  api: TablesApi,
  table: string,
  policy: PrivacyPolicy,
  etag: string | undefined
): Promise<Privacy> {
  const result = await api.client.privacy.put(table, policy, { ifMatch: etag });
  return { status: result.data, etag: result.etag ?? result.data.etag };
}

/** The most documents a sample holds when no keys are given. */
export const SAMPLE_LIMIT = 5;

/** What a policy would find in a few documents. Nothing is changed. */
export async function previewPrivacyPolicy(
  api: TablesApi,
  table: string,
  policy: PrivacyPolicy,
  keys: string[],
  signal?: AbortSignal
): Promise<PrivacyPreview> {
  const result = await api.client.privacy.preview(
    table,
    { policy, sample: keys.length > 0 ? { keys } : { limit: SAMPLE_LIMIT } },
    signal
  );
  return result.data;
}

/** Starts a scan of the whole table with the saved policy. */
export async function startPrivacyScan(api: TablesApi, table: string): Promise<PrivacyScan> {
  return (await api.client.privacy.startScan(table)).data;
}

export async function getPrivacyScan(
  api: TablesApi,
  table: string,
  scan: string,
  signal?: AbortSignal
): Promise<PrivacyScan> {
  return (await api.client.privacy.getScan(table, scan, signal)).data;
}

export async function listPrivacyFindings(
  api: TablesApi,
  table: string,
  filters: FindingFilters,
  size: number,
  cursor: string | undefined,
  signal?: AbortSignal
): Promise<PrivacyFindingsPage> {
  const result = await api.client.privacy.findings(table, {
    document: filters.document || undefined,
    field: filters.field || undefined,
    category: filters.category || undefined,
    cursor,
    limit: size,
    signal,
  });
  return result.data;
}

// How privacy reads.

const SCAN_OPEN: ReadonlyArray<PrivacyScan["phase"]> = ["queued", "running", "processing"];

/** True while a scan is still reading the table. */
export function isScanOpen(scan: Pick<PrivacyScan, "phase"> | null | undefined): boolean {
  return !!scan && SCAN_OPEN.includes(scan.phase);
}

/** Off with no policy, Scanning while a scan reads the table, and On otherwise. */
export function privacyStatus(
  status: Pick<PrivacyStatus, "configured">,
  scan: Pick<PrivacyScan, "phase"> | null | undefined
): StatusValue {
  if (!status.configured) return { kind: "neutral", label: "Off" };
  if (isScanOpen(scan)) return { kind: "info", label: "Scanning" };
  return { kind: "ok", label: "On" };
}

export const MODES: ReadonlyArray<{
  value: PrivacyPolicy["mode"];
  label: string;
  help: string;
  /** Why the mode cannot be chosen, when it cannot. */
  unavailable?: string;
}> = [
  {
    value: "monitor",
    label: "Monitor",
    help: "Findings are recorded. Search and AI use the documents as they are.",
  },
  {
    value: "redact_for_search_and_ai",
    label: "Redact for search and AI",
    help: "Search and AI use the documents with what was found replaced. A document is held back from them until it has been inspected.",
  },
  {
    value: "redact_before_storage",
    label: "Redact before storage",
    help: "What is found is replaced before a document is stored.",
    unavailable: "The server does not offer this mode yet.",
  },
];

export const SENSITIVITIES: ReadonlyArray<{
  value: NonNullable<PrivacyPolicy["sensitivity"]>;
  label: string;
  /** How sure the detector must be before it reports a finding. */
  threshold: number;
}> = [
  { value: "conservative", label: "Conservative", threshold: 0.75 },
  { value: "balanced", label: "Balanced", threshold: 0.5 },
  { value: "thorough", label: "Thorough", threshold: 0.3 },
];

export const REPLACEMENTS: ReadonlyArray<{
  value: NonNullable<PrivacyPolicy["replacement"]>;
  label: string;
}> = [
  { value: "category", label: "The category's name" },
  { value: "mask", label: "[REDACTED]" },
  { value: "remove", label: "Nothing: the text is removed" },
];

export const CATEGORY_GROUPS: ReadonlyArray<{
  value: NonNullable<PrivacyPolicy["category_groups"]>[number];
  label: string;
}> = [
  { value: "contact_details", label: "Contact details" },
  { value: "personal_identifiers", label: "Personal identifiers" },
  { value: "financial", label: "Financial information" },
  { value: "credentials", label: "Credentials" },
];

export function modeLabel(mode: string | undefined): string | null {
  if (!mode) return null;
  return MODES.find((entry) => entry.value === mode)?.label ?? humanize(mode);
}

export function sensitivityLabel(sensitivity: string | undefined): string | null {
  if (!sensitivity) return null;
  return SENSITIVITIES.find((entry) => entry.value === sensitivity)?.label ?? humanize(sensitivity);
}

export function replacementLabel(replacement: string | undefined): string | null {
  if (!replacement) return null;
  return REPLACEMENTS.find((entry) => entry.value === replacement)?.label ?? humanize(replacement);
}

/** A category as a person reads it: "phone_number" reads "Phone number". */
export function categoryLabel(category: string): string {
  return humanize(category);
}

function count(value: number | null | undefined): string {
  return typeof value === "number" ? formatCount(value) : "an unknown number";
}

/** How much of the table has been inspected, or null while the server is still counting. */
export function coverageSentence(status: PrivacyStatus): string | null {
  const coverage = status.coverage;
  if (!status.configured) return null;
  if (!coverage?.available) return "Being counted";
  return `${count(coverage.current)} of ${count(coverage.total)} inspected, ${count(coverage.pending)} pending, ${count(coverage.failed)} failed`;
}

/** How many documents hold findings, and how many findings there are of each category. */
export function findingsSentence(status: PrivacyStatus): string | null {
  const coverage = status.coverage;
  if (!status.configured || !coverage?.available) return null;
  const documents = coverage.with_findings ?? 0;
  const head =
    documents === 0
      ? "None detected"
      : documents === 1
        ? "In 1 document"
        : `In ${formatCount(documents)} documents`;
  const categories = Object.entries(coverage.categories ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([category, found]) => `${categoryLabel(category)} ${formatCount(found)}`);
  return categories.length > 0 ? `${head}: ${categories.join(", ")}` : head;
}

/** How many documents protected search and AI can use, for a policy that redacts for them. */
export function protectedSentence(status: PrivacyStatus): string | null {
  const coverage = status.coverage;
  if (status.policy?.mode !== "redact_for_search_and_ai" || !coverage?.available) return null;
  return `${count(coverage.protected_ready)} ready, ${count(coverage.protected_blocked)} held back`;
}

const SCAN_WORDS: Record<PrivacyScan["phase"], string> = {
  queued: "Queued",
  running: "Running",
  processing: "Processing",
  succeeded: "Complete",
  failed: "Failed",
  superseded: "Replaced by a newer scan",
};

/** Where the last scan is, when it was last heard from, and what it has done. */
export function scanSentence(scan: PrivacyScan | null | undefined): string | null {
  if (!scan) return null;
  const when = scan.updated_at_millis ? `, ${formatDateTime(scan.updated_at_millis)}` : "";
  return `${SCAN_WORDS[scan.phase] ?? humanize(scan.phase)}${when}. ${formatCount(scan.scanned ?? 0)} examined, ${formatCount(scan.reprocessed ?? 0)} scheduled, ${formatCount(scan.failed ?? 0)} failed.`;
}

/** What the server reported for the documents a scan could not inspect, or null. */
export function scanFailures(scan: PrivacyScan | null | undefined): string | null {
  if (!scan) return null;
  const parts: string[] = [];
  if (scan.last_error) parts.push(scan.last_error);
  if (scan.failures && scan.failures.length > 0) {
    parts.push(JSON.stringify(scan.failures, null, 2));
  }
  return parts.length > 0 ? parts.join("\n") : null;
}

/** The place of a finding in its field, in bytes: "12 to 27". */
export function findingSpan(finding: Pick<PrivacyFinding, "start" | "end">): string {
  return `${finding.start} to ${finding.end}`;
}

/** How sure the detector was, or null when it does not say. */
export function findingConfidence(finding: Pick<PrivacyFinding, "confidence">): string | null {
  return typeof finding.confidence === "number" ? finding.confidence.toFixed(2) : null;
}

export function findingKey(finding: PrivacyFinding): string {
  return `${finding.document}:${finding.field}:${finding.category}:${finding.start}:${finding.end}`;
}

// The form of the policy.

/** What the Policy section holds, as its controls hold it. */
export interface PolicyForm {
  /** The fields to inspect, separated by commas. */
  fields: string;
  groups: string[];
  mode: PrivacyPolicy["mode"];
  sensitivity: NonNullable<PrivacyPolicy["sensitivity"]>;
  replacement: NonNullable<PrivacyPolicy["replacement"]>;
  /** Custom categories, as JSON. Empty for none. */
  categories: string;
  /** The producer, as JSON. Empty for the server's own detector. */
  producer: string;
}

/** The policy a table with none starts from. */
export const DEFAULT_POLICY_FORM: PolicyForm = {
  fields: "body",
  groups: CATEGORY_GROUPS.map((group) => group.value),
  mode: "monitor",
  sensitivity: "balanced",
  replacement: "category",
  categories: "",
  producer: "",
};

function jsonOrEmpty(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (Array.isArray(value) && value.length === 0) return "";
  return JSON.stringify(value, null, 2);
}

/** The form for the policy the server holds, or the starting form when there is none. */
export function formFromPolicy(policy: PrivacyPolicy | undefined | null): PolicyForm {
  if (!policy) return DEFAULT_POLICY_FORM;
  return {
    fields: policy.fields.join(", "),
    groups: [...(policy.category_groups ?? [])],
    mode: policy.mode,
    sensitivity: policy.sensitivity ?? "balanced",
    replacement: policy.replacement ?? "category",
    categories: jsonOrEmpty(policy.categories),
    producer: jsonOrEmpty(policy.producer),
  };
}

/** The fields a form names, without the blanks between commas. */
export function policyFields(form: Pick<PolicyForm, "fields">): string[] {
  return form.fields
    .split(",")
    .map((field) => field.trim())
    .filter(Boolean);
}

/** The policy a form holds, or what is wrong with it. `kept` is what the form has no control for. */
export function policyFromForm(
  form: PolicyForm,
  kept: Pick<PrivacyPolicy, "execution"> = {}
): { policy?: PrivacyPolicy; error?: string } {
  const fields = policyFields(form);
  if (fields.length === 0) return { error: "Enter at least one field to inspect." };
  let categories: PrivacyPolicy["categories"];
  if (form.categories.trim()) {
    try {
      categories = JSON.parse(form.categories);
    } catch {
      return { error: "The custom categories are not valid JSON." };
    }
    if (!Array.isArray(categories)) {
      return { error: "The custom categories are a JSON array, one object for each category." };
    }
  }
  let producer: PrivacyPolicy["producer"];
  if (form.producer.trim()) {
    try {
      producer = JSON.parse(form.producer);
    } catch {
      return { error: "The producer is not valid JSON." };
    }
    if (typeof producer !== "object" || producer === null || Array.isArray(producer)) {
      return { error: "The producer is one JSON object." };
    }
  }
  if (form.groups.length === 0 && !categories?.length) {
    return { error: "Choose a category group, or add a custom category." };
  }
  return {
    policy: {
      mode: form.mode,
      fields,
      category_groups: form.groups as PrivacyPolicy["category_groups"],
      sensitivity: form.sensitivity,
      replacement: form.replacement,
      ...(categories ? { categories } : {}),
      ...(producer ? { producer } : {}),
      ...(kept.execution ? { execution: kept.execution } : {}),
    },
  };
}

/** True when two forms hold the same policy. */
export function samePolicyForm(a: PolicyForm, b: PolicyForm): boolean {
  return (
    policyFields(a).join(",") === policyFields(b).join(",") &&
    [...a.groups].sort().join(",") === [...b.groups].sort().join(",") &&
    a.mode === b.mode &&
    a.sensitivity === b.sensitivity &&
    a.replacement === b.replacement &&
    a.categories.trim() === b.categories.trim() &&
    a.producer.trim() === b.producer.trim()
  );
}

/**
 * The form with one category asked to be surer before it reports a finding:
 * its threshold is raised by a tenth, from its own or from the sensitivity's.
 * Null when the custom categories cannot be read.
 */
export function raiseCategoryThreshold(
  form: PolicyForm,
  category: string
): { form: PolicyForm; threshold: number } | null {
  let categories: Array<{ name: string; description?: string; threshold?: number }> = [];
  if (form.categories.trim()) {
    try {
      const parsed = JSON.parse(form.categories);
      if (!Array.isArray(parsed)) return null;
      categories = parsed;
    } catch {
      return null;
    }
  }
  const at = categories.findIndex((entry) => entry?.name === category);
  const existing = at >= 0 ? categories[at] : undefined;
  const base =
    existing?.threshold ??
    SENSITIVITIES.find((entry) => entry.value === form.sensitivity)?.threshold ??
    0.5;
  const threshold = Math.min(1, Math.round((base + 0.1) * 100) / 100);
  const changed = { ...(existing ?? { name: category }), threshold };
  const next =
    at >= 0 ? categories.map((entry, i) => (i === at ? changed : entry)) : [...categories, changed];
  return { form: { ...form, categories: JSON.stringify(next, null, 2) }, threshold };
}

/** The sample keys as typed, one to a line. */
export function sampleKeys(text: string): string[] {
  return [...new Set(text.split("\n").map((key) => key.trim()))].filter(Boolean);
}

/** The most keys one sample takes. */
export const SAMPLE_KEYS_LIMIT = 50;

// Permissions. The server asks for the Admin permission on a table to read or change its privacy.

/** True for a person the server shows a table's privacy to. */
export function readsPrivacy(hasPermission: HasPermission, table: string): boolean {
  return hasPermission(table, "table", "admin");
}

// Sentences.

/** Shown in place of the privacy pages for a person without the Admin permission on the table. */
export const PRIVACY_READ_NOTICE =
  "Only a person with the Admin permission on this table can see its privacy policy and findings.";

export const PRIVACY_DESCRIPTION =
  "Finds sensitive information in the fields you choose, and decides how search and AI may use it. Finding nothing in a document does not prove it holds nothing sensitive.";

/** What turning redaction on can do, stated before it is saved. */
export const REDACTION_IMPACT =
  "Documents that are waiting to be inspected, or that failed inspection, can be missing from protected search and AI until they are inspected and indexed.";

export type PrivacyAction = "load" | "save" | "preview" | "scan" | "load-scan" | "findings";

const FALLBACK: Record<PrivacyAction, string> = {
  load: "The privacy policy could not be loaded. Retry in a moment.",
  save: "The policy could not be saved. Try again in a moment.",
  preview: "The sample could not be scanned. Try again in a moment.",
  scan: "The scan could not be started. Try again in a moment.",
  "load-scan": "The scan's progress could not be loaded.",
  findings: "The findings could not be loaded. Retry in a moment.",
};

function errorCode(error: unknown): string | null {
  const body = (error as { body?: unknown } | null)?.body;
  const code = (body as { code?: unknown } | null)?.code;
  return typeof code === "string" ? code : null;
}

/** What to say when a request about privacy fails. Text from the server is never shown. */
export function privacyErrorMessage(action: PrivacyAction, error: unknown): string {
  const status = statusOfError(error);
  if (status === 403) return PRIVACY_READ_NOTICE;
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const code = errorCode(error);
  if (code === "ModelNotFound") {
    return "This server does not have the model that inspects documents. Download it, or name another producer in the policy.";
  }
  if (status === 404) {
    if (code === "privacy_not_configured" || action === "scan" || action === "findings") {
      return "This table has no privacy policy. Save one in Privacy settings first.";
    }
    return "This table no longer exists.";
  }
  if ((status === 409 || status === 412) && action === "save") {
    return "The policy was changed elsewhere while you were editing. Reload the policy, then make your changes again.";
  }
  if (status === 400) {
    if (action === "save" || action === "preview") {
      return "The server did not accept this policy. Check its fields, its categories and its producer.";
    }
    if (action === "findings") return "The server did not accept these filters.";
  }
  if (status === 422) {
    if (action === "save" || action === "preview") {
      return "The server cannot apply this policy to this table. Check the mode and the producer.";
    }
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}
