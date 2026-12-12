import { describe, expect, it } from "vitest";
import {
  APPLE_OCR_READER,
  autoPrompt,
  defaultReadForm,
  findIndexedResult,
  formatBox,
  type ReadAsked,
  type ReadImage,
  type ReadRun,
  readBody,
  readFields,
  readFound,
  readNothing,
  readParams,
  readRawRequest,
  readReadForm,
  readRequest,
  regionBox,
} from "./read";

const png = (id: string, type = "image/png"): ReadImage => ({
  id,
  name: `${id}.png`,
  type,
  dataUri: "data:image/png;base64,AAAA",
  width: 200,
  height: 100,
});

const available = { available: true };

describe("read request", () => {
  it("names what is missing", () => {
    expect(readRequest(defaultReadForm(), [], available).needs).toBe("Choose a reader.");
    expect(readRequest({ ...defaultReadForm(), model: "m" }, [], available).needs).toBe(
      "Add at least one image."
    );
    expect(
      readRequest({ ...defaultReadForm(), model: "m", maxTokens: "1.5" }, [png("a")], available)
        .needs
    ).toBe("Enter max tokens as a whole number above 0.");
  });

  it("sends a model its prompt and most tokens", () => {
    const { request } = readRequest(
      { ...defaultReadForm(), model: "florence", prompt: " <OCR> ", maxTokens: "64" },
      [png("a"), png("b")],
      available
    );
    expect(request).toEqual({
      path: "/read",
      body: { model: "florence", prompt: "<OCR>", max_tokens: 64 },
      images: ["a", "b"],
    });
    expect(readBody(request as ReadAsked, [png("a")])).toEqual({
      images: [{ url: "data:image/png;base64,AAAA" }],
      model: "florence",
      prompt: "<OCR>",
      max_tokens: 64,
    });
  });

  it("sends Apple Vision OCR its level and languages, and no model", () => {
    const form = {
      ...defaultReadForm(),
      model: APPLE_OCR_READER,
      prompt: "ignored",
      languages: "en-US, fr-FR,",
    };
    expect(readRequest(form, [png("a")], available).request).toEqual({
      path: "/_antfarm/readers/apple",
      body: { recognition_level: "accurate", recognition_languages: ["en-US", "fr-FR"] },
      images: ["a"],
    });
    expect(readRequest(form, [png("a", "image/webp")], available).needs).toMatch(/PNG and JPEG/);
    expect(readRequest(form, [png("a")], { available: false }).needs).toMatch(/only on/);
    expect(readRequest({ ...form, languages: " , " }, [png("a")], available).needs).toBe(
      "Enter at least one language."
    );
  });

  it("shows each image in Raw by its name and size", () => {
    const { request } = readRequest({ ...defaultReadForm(), model: "m" }, [png("a")], available);
    expect(readRawRequest(request as ReadAsked, [png("a")])).toContain(
      "data URI of a.png, 200 × 100 px"
    );
  });
});

describe("read address", () => {
  it("keeps the settings and the count of images, and reads them back", () => {
    const form = { ...defaultReadForm(), model: "m", prompt: "", maxTokens: "32", images: 2 };
    const params = readParams(form);
    params.set("model", "m");
    expect(params.get("images")).toBe("2");
    expect(readReadForm(params, form)).toEqual(form);
    expect(readReadForm(params, null)).toEqual(form);
  });

  it("never holds the prompt, which the form held keeps", () => {
    const form = { ...defaultReadForm(), model: "m", prompt: "marker-read-prompt", images: 1 };
    const params = readParams(form);
    params.set("model", "m");
    expect(params.toString()).not.toContain("marker-read-prompt");
    expect(params.has("prompt")).toBe(false);
    expect(readReadForm(params, form)?.prompt).toBe("marker-read-prompt");
    expect(readReadForm(params, null)?.prompt).toBe("");
  });

  it("gives the prompt a reader starts with when the form holds none of its own", () => {
    const params = new URLSearchParams("model=florence-2&images=1");
    expect(readReadForm(params, null)?.prompt).toBe("<OCR>");
    expect(readReadForm(params, { ...defaultReadForm(), prompt: "<s_cord-v2>" })?.prompt).toBe(
      "<OCR>"
    );
  });

  it("ignores a prompt an older address held", () => {
    const params = new URLSearchParams("model=m&images=1&prompt=marker-old-prompt");
    expect(readReadForm(params, null)?.prompt).toBe("");
  });

  it("keeps Apple Vision OCR's settings", () => {
    const form = {
      ...defaultReadForm(),
      model: APPLE_OCR_READER,
      level: "fast" as const,
      images: 1,
    };
    const params = readParams(form);
    params.set("model", APPLE_OCR_READER);
    expect(params.get("prompt")).toBeNull();
    expect(readReadForm(params, form)).toEqual(form);
  });

  it("holds no run without a count of images", () => {
    expect(readReadForm(new URLSearchParams("model=m"), null)).toBeNull();
    expect(readReadForm(new URLSearchParams("model=m&images=0"), null)).toBeNull();
  });
});

describe("read result", () => {
  const run = (data: ReadRun["answer"]["data"]): ReadRun => ({
    sent: { path: "/read", body: { model: "m" }, images: ["a", "b"] },
    answer: { model: "m", data },
    took: 5,
    images: [png("a"), png("b")],
  });

  it("maps results to images by their index, in whatever order they arrive", () => {
    const results = [
      { index: 1, text: "second" },
      { index: 0, text: "first" },
    ];
    expect(findIndexedResult(results, 0)?.text).toBe("first");
    expect(findIndexedResult(results, 1)?.text).toBe("second");
    expect(findIndexedResult(results, 2)).toBeNull();
  });

  it("offers fields and regions when some image has them", () => {
    const found = readFound(
      run([
        { index: 0, text: "a", fields: { total: "$99.00", lines: [1, 2] } },
        { index: 1, text: "b", regions: [{ text: "b", bbox: [0, 0, 1, 1] }] },
      ])
    );
    expect(found).toEqual({ fields: true, regions: true });
    expect(readFields({ index: 0, fields: { total: "$99.00", lines: [1, 2] } })).toEqual([
      { name: "total", value: "$99.00" },
      { name: "lines", value: "[1,2]" },
    ]);
  });

  it("says when nothing was found", () => {
    expect(readNothing(run([{ index: 0, text: " ", regions: [], fields: null }]))).toBe(true);
    expect(readNothing(run([{ index: 0, text: "x" }]))).toBe(false);
  });

  it("draws a region from its corners, in pixels of the image", () => {
    expect(regionBox({ text: "t", bbox: [20, 10, 120, 60] }, { width: 200, height: 100 })).toEqual({
      left: 10,
      top: 10,
      width: 50,
      height: 50,
    });
    expect(regionBox({ text: "t", bbox: null }, { width: 200, height: 100 })).toBeNull();
    expect(regionBox({ text: "t", bbox: [5, 5, 1, 1] }, { width: 200, height: 100 })).toBeNull();
    expect(formatBox({ text: "t", bbox: [39.3, 29.4, 157.1, 54] })).toBe("39, 29 to 157, 54");
  });

  it("fills in the prompt a reader needs and keeps one the person wrote", () => {
    expect(autoPrompt("naver/donut-base", "")).toBe("<s_cord-v2>");
    expect(autoPrompt("microsoft/florence-2", "<s_cord-v2>")).toBe("<OCR>");
    expect(autoPrompt("other", "<OCR>")).toBe("");
    expect(autoPrompt("microsoft/florence-2", "Describe it")).toBe("Describe it");
  });
});
