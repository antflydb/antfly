import { describe, expect, it } from "vitest";
import {
  CHUNK_SAMPLES,
  type ChunkRun,
  chunkedText,
  chunkJson,
  chunkModel,
  chunkParams,
  chunkRequest,
  defaultChunkForm,
  readChunkForm,
} from "./chunk";

const sample = () => ({ ...defaultChunkForm(), text: CHUNK_SAMPLES[0].text });

describe("chunk request", () => {
  it("names what is missing", () => {
    expect(chunkRequest(defaultChunkForm()).needs).toBe("Enter the text to chunk.");
    expect(chunkRequest({ ...sample(), model: "" }).needs).toBe("Choose a chunking model.");
    expect(chunkRequest({ ...sample(), target: "10" }).needs).toMatch(/target tokens/);
  });

  it("sends the fixed chunker's settings without a threshold", () => {
    expect(chunkRequest({ ...defaultChunkForm(), text: "one two" }).request).toEqual({
      input: "one two",
      config: {
        model: "fixed",
        text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
        max_chunks: 50,
      },
    });
  });

  it("sends a model's threshold and no overlap", () => {
    const request = chunkRequest({ ...sample(), model: "semantic", target: "0" }).request;
    expect(request?.config.threshold).toBe(0.5);
    expect(request?.config.text.overlap_tokens).toBe(0);
    expect(request?.config.text.target_tokens).toBe(0);
  });
});

describe("chunk address", () => {
  it("round-trips a request's settings through the address, with the text of the form held", () => {
    const form = { ...defaultChunkForm(), text: "short text", separator: ". ", overlap: "20" };
    const params = chunkParams(form);
    expect(params.get("separator")).toBe("sentence");
    expect(readChunkForm(params, form)).toEqual(form);
  });

  it("never holds the text", () => {
    const params = chunkParams({ ...defaultChunkForm(), text: "marker-chunk-text" });
    expect(params.toString()).not.toContain("marker-chunk-text");
    expect(params.has("text")).toBe(false);
  });

  it("keeps a model's threshold in place of the overlap and separator", () => {
    const params = chunkParams({ ...sample(), model: "semantic", threshold: "0.7" });
    params.set("model", "semantic");
    expect(params.has("overlap")).toBe(false);
    expect(readChunkForm(params, sample())?.threshold).toBe("0.7");
    expect(readChunkForm(params, sample())?.model).toBe("semantic");
  });

  it("holds no request without settings, or without a form held", () => {
    expect(readChunkForm(new URLSearchParams("model=fixed"), sample())).toBe(null);
    expect(readChunkForm(chunkParams(sample()), null)).toBe(null);
    const params = chunkParams({ ...sample(), target: "300" });
    expect(readChunkForm(params, defaultChunkForm())).toEqual({
      ...defaultChunkForm(),
      target: "300",
    });
  });

  it("ignores a text an older address held", () => {
    const params = chunkParams(sample());
    params.set("text", "marker-old-text");
    expect(readChunkForm(params, null)).toBe(null);
    expect(readChunkForm(params, sample())?.text).toBe(CHUNK_SAMPLES[0].text);
  });
});

describe("chunk result", () => {
  const run: ChunkRun = {
    sent: {
      input: "alpha beta",
      config: {
        model: "fixed",
        text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
        max_chunks: 50,
      },
    },
    answer: {
      model: "fixed",
      cache_hit: false,
      data: [
        { id: 0, text: "alpha", start_char: 0, end_char: 5 },
        { id: 1, text: "beta", start_char: 6, end_char: 10 },
      ],
    } as ChunkRun["answer"],
    took: 4,
  };

  it("reads the chunks of the text that was sent", () => {
    const document = chunkedText(run);
    expect(document.text).toBe("alpha beta");
    expect(document.chunks.map((chunk) => [chunk.start, chunk.end, chunk.tokens])).toEqual([
      [0, 5, 2],
      [6, 10, 1],
    ]);
    expect(chunkModel(run)).toBe("fixed");
  });

  it("copies the chunks as JSON", () => {
    expect(JSON.parse(chunkJson(chunkedText(run)))[1]).toEqual({
      id: "1",
      start_char: 6,
      end_char: 10,
      text: "beta",
    });
  });
});
