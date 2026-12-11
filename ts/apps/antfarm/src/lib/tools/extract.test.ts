import { beforeEach, describe, expect, it } from "vitest";
import {
  dataJson,
  dataRows,
  defaultExtractForm,
  EXTRACT_SAMPLES,
  type ExtractForm,
  type ExtractRun,
  entitiesSummary,
  extractParams,
  extractRequest,
  extractStructure,
  foundEntities,
  instanceCount,
  labelCounts,
  readExtractForm,
  readPartialExtractForm,
  shownEntities,
  withSample,
} from "./extract";

const entitySample = () => {
  const sample = EXTRACT_SAMPLES[0];
  if (!sample) throw new Error("no sample");
  return withSample({ ...defaultExtractForm(), model: "mock-extractor" }, sample);
};
const dataSample = () => {
  const sample = EXTRACT_SAMPLES.find((entry) => entry.mode === "structured");
  if (!sample) throw new Error("no sample");
  return withSample({ ...defaultExtractForm(), model: "mock-extractor" }, sample);
};

describe("extract request", () => {
  it("names what is missing", () => {
    expect(extractRequest(defaultExtractForm()).needs).toBe("Choose an extraction model.");
    const named = { ...defaultExtractForm(), model: "m" };
    expect(extractRequest(named).needs).toBe("Enter the text to extract from.");
    expect(extractRequest({ ...named, text: "t", labels: [] }).needs).toBe(
      "Add at least one entity label."
    );
    const structured: ExtractForm = { ...named, text: "t", mode: "structured" };
    expect(extractRequest({ ...structured, structures: [] }).needs).toBe(
      "Add at least one structure."
    );
    expect(
      extractRequest({ ...structured, structures: [extractStructure("", [["a", "str"]])] }).needs
    ).toBe("Name every structure.");
    expect(
      extractRequest({ ...structured, structures: [extractStructure("person", [["", "str"]])] })
        .needs
    ).toBe("Name every field of person.");
    expect(
      extractRequest({
        ...structured,
        structures: [extractStructure("person", [["name", "str"]]), extractStructure("person")],
      }).needs
    ).toBe("Give each structure its own name.");
    expect(extractRequest({ ...structured, threshold: "120" }).needs).toBe(
      "Enter a threshold from 0 to 100 percent."
    );
  });

  it("asks for entities with their confidence and their place in the text", () => {
    const { request } = extractRequest(entitySample());
    expect(request?.schema).toEqual({
      entities: ["person", "organization", "location", "product", "date"],
    });
    expect(request?.options).toEqual({ include_confidence: true, include_spans: true });
  });

  it("asks for structured data with the schema, the threshold and the switches", () => {
    const { request } = extractRequest({ ...dataSample(), confidence: true });
    expect(request?.schema).toEqual({
      structures: { person: { fields: { name: "str", age: "str", company: "str", role: "str" } } },
    });
    expect(request?.options).toEqual({
      threshold: 0.3,
      include_confidence: true,
      include_spans: false,
    });
  });
});

describe("extract address", () => {
  beforeEach(() => localStorage.clear());

  it("round-trips an entity request through the address", () => {
    const form = { ...entitySample(), lowest: "80" };
    const params = extractParams(form);
    params.set("model", "mock-extractor");
    const read = readExtractForm(params);
    expect(read?.mode).toBe("entities");
    expect(read?.lowest).toBe("80");
    expect(read && extractRequest(read).request).toEqual(extractRequest(form).request);
  });

  it("round-trips a structured request through the address", () => {
    const form = { ...dataSample(), spans: true, threshold: "45" };
    const params = extractParams(form);
    params.set("model", "mock-extractor");
    const read = readExtractForm(params);
    expect(read?.mode).toBe("structured");
    expect(read && extractRequest(read).request).toEqual(extractRequest(form).request);
  });

  it("does not run an address without text or labels", () => {
    expect(readExtractForm(new URLSearchParams("label=person"))).toBe(null);
    expect(readExtractForm(new URLSearchParams("text=hello"))).toBe(null);
    expect(readExtractForm(new URLSearchParams("mode=structured&text=hello&schema=nope"))).toBe(
      null
    );
  });

  it("loads the start of a long text and does not run it", () => {
    const params = extractParams({ ...entitySample(), text: "x".repeat(3000) });
    localStorage.clear();
    expect(readExtractForm(params)).toBe(null);
    expect(readPartialExtractForm(params)?.text.length).toBeLessThan(3000);
  });
});

describe("extract result", () => {
  const entityRun: ExtractRun = {
    sent: {
      model: "m",
      inputs: [{ content: "Tim Cook runs Apple in Cupertino." }],
      schema: { entities: ["person", "organization", "location"] },
      options: { include_confidence: true, include_spans: true },
    },
    answer: {
      model: "m",
      data: [
        {
          entities: [
            { text: "Apple", label: "organization", start: 14, end: 19, score: 0.9 },
            { text: "Tim Cook", label: "person", start: 0, end: 8, score: 0.99 },
            { text: "Cupertino", label: "location", start: 23, end: 32, score: 0.4 },
          ],
        },
      ],
    },
    took: 12,
  };

  it("orders entities by their place and filters them by the lowest confidence", () => {
    const found = foundEntities(entityRun);
    expect(found.map((entity) => entity.text)).toEqual(["Tim Cook", "Apple", "Cupertino"]);
    expect(shownEntities(found, "50").map((entity) => entity.text)).toEqual(["Tim Cook", "Apple"]);
    expect(shownEntities(found, "")).toHaveLength(3);
    expect(labelCounts(found)).toEqual([
      { label: "location", count: 1 },
      { label: "organization", count: 1 },
      { label: "person", count: 1 },
    ]);
    expect(entitiesSummary(2, 3, "m")).toBe("2 of 3 entities found by m shown.");
  });

  it("flattens structured data into rows, a list field into one row per value", () => {
    const run: ExtractRun = {
      sent: {
        model: "m",
        inputs: [{ content: "John Smith works at Google and Meta." }],
        schema: { structures: { person: { fields: { name: "str", company: "list" } } } },
        options: { threshold: 0.3, include_confidence: false, include_spans: false },
      },
      answer: {
        data: [
          {
            structures: {
              person: [
                {
                  name: { value: "John Smith" },
                  company: [{ value: "Google" }, { value: "Meta" }],
                },
              ],
            },
          },
        ],
      },
      took: 5,
    };
    expect(instanceCount(run)).toBe(1);
    expect(dataRows(run).map((row) => [row.field, row.value])).toEqual([
      ["name", "John Smith"],
      ["company", "Google"],
      ["company", "Meta"],
    ]);
    expect(JSON.parse(dataJson(run)).person).toHaveLength(1);
  });
});
