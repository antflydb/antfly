import { describe, expect, it } from "vitest";
import {
  artifactErrorMessage,
  artifactPath,
  artifactProblem,
  artifactStatus,
  artifactsPath,
  isJobDone,
  parsePassLimit,
  reprocessCounts,
  reprocessFailuresJson,
  reprocessJobStatus,
  reprocessPassStatus,
  reprocessTablePath,
} from "./artifacts";

describe("addresses", () => {
  it("keeps the document key and the job in the address", () => {
    expect(artifactsPath("docs")).toBe("/tables/docs/artifacts");
    expect(artifactsPath("docs", "doc:a b")).toBe("/tables/docs/artifacts?key=doc%3Aa+b");
    expect(artifactPath("docs", "doc/a", "units v1")).toBe(
      "/tables/docs/documents/doc%2Fa/artifacts/units%20v1"
    );
    expect(reprocessTablePath("docs")).toBe("/tables/docs/reprocess/new");
    expect(reprocessTablePath("docs", { artifact: "units", id: "7" })).toBe(
      "/tables/docs/reprocess/new?artifact=units&job=7"
    );
  });
});

describe("how an artifact reads", () => {
  it("has one status word", () => {
    expect(artifactStatus({ merge_status: "complete" } as never).label).toBe("Ready");
    expect(artifactStatus({ merge_status: "pending" } as never).label).toBe("Merging");
    expect(artifactStatus({ unsupported_reason: "no reader" } as never).label).toBe("Unsupported");
    expect(
      artifactStatus({ last_error_code: "ocr_failed", merge_status: "complete" } as never)
    ).toEqual({ kind: "error", label: "Failed" });
  });

  it("gives what the server reported for the error log", () => {
    expect(
      artifactProblem({ last_error_code: "ocr_failed", last_error_message: "page 3" } as never)
    ).toBe("ocr_failed\npage 3");
    expect(artifactProblem({} as never)).toBeNull();
  });
});

describe("how a reprocess job reads", () => {
  it("has one status word for each phase", () => {
    expect(reprocessJobStatus({ phase: "queued" }).label).toBe("Queued");
    expect(reprocessJobStatus({ phase: "running" }).label).toBe("Running");
    expect(reprocessJobStatus({ phase: "succeeded" }).label).toBe("Complete");
    expect(reprocessJobStatus({ phase: "failed" }).label).toBe("Failed");
    expect(reprocessJobStatus({ phase: "cancelled" }).label).toBe("Canceled");
    expect(isJobDone({ phase: "running" })).toBe(false);
    expect(isJobDone({ phase: "cancelled" })).toBe(true);
    expect(reprocessPassStatus({ reprocess_status: "in_progress" }).label).toBe("Partial");
  });

  it("states the counts in one sentence", () => {
    expect(reprocessCounts({ scanned: 1200, reprocessed: 1100, skipped: 90, failed: 10 })).toBe(
      "Scanned 1,200, reprocessed 1,100, skipped 90, failed 10. Pending shards: 0."
    );
    expect(reprocessFailuresJson({ failures: [] })).toBeNull();
    expect(reprocessFailuresJson({ failures: [{ key: "a" }] })).toContain('"key": "a"');
  });

  it("reads the pass limit", () => {
    expect(parsePassLimit("")).toEqual({ limit: null });
    expect(parsePassLimit(" 50 ")).toEqual({ limit: 50 });
    expect(parsePassLimit("0").error).toBeTruthy();
    expect(parsePassLimit("ten").error).toBeTruthy();
  });
});

describe("artifactErrorMessage", () => {
  it("chooses a sentence by status and never shows the server's text", () => {
    expect(artifactErrorMessage("start-job", { status: 404, message: "nope" })).toBe(
      "This table builds no artifact with this name. Check the artifact name."
    );
    expect(artifactErrorMessage("cancel-job", { status: 404 })).toBe("This job no longer exists.");
    expect(artifactErrorMessage("list", { status: 403 })).toMatch(/not allowed/);
    expect(artifactErrorMessage("load", new Error("x"))).toBe(
      "The artifact could not be loaded. Retry in a moment."
    );
  });
});
