import { beforeEach, describe, expect, it, vi } from "vitest";
import { runModel } from "@/lib/model-playground";
import {
  audioReaderChoices,
  defaultTranscribeForm,
  rawRequests,
  readTranscribeForm,
  runTranscription,
  stopRun,
  type TranscribeAudio,
  TranscriptProblem,
  transcribeParams,
  transcribeSettings,
  transcriptText,
  voiceDetectors,
} from "./transcribe";

vi.mock("@/lib/model-playground", async (original) => ({
  ...(await original<typeof import("@/lib/model-playground")>()),
  runModel: vi.fn(),
}));

const run = vi.mocked(runModel);
const inference = { apiUrl: "/ai/v1" };

const long: TranscribeAudio = {
  name: "long.wav",
  base64: "d2F2",
  url: "data:audio/wav;base64,d2F2",
  mimeType: "audio/wav",
  size: 3,
  duration: 31,
};

describe("transcribe settings", () => {
  it("names what is missing", () => {
    const form = defaultTranscribeForm();
    expect(transcribeSettings(form, true).needs).toBe("Choose a transcription model.");
    expect(transcribeSettings({ ...form, model: "m", voice: true }, true).needs).toBe(
      "Choose a voice detection model."
    );
    expect(
      transcribeSettings(
        { ...form, model: "m", voice: true, voiceModel: "v", threshold: "2" },
        true
      ).needs
    ).toBe("Enter a speech threshold from 0 to 1.");
    expect(transcribeSettings({ ...form, model: "m", cleanup: true }, true).needs).toBe(
      "Choose a cleanup model."
    );
  });

  it("sends a language only to a model that takes one", () => {
    const form = { ...defaultTranscribeForm(), model: "m", language: "en" };
    expect(transcribeSettings(form, true).settings?.language).toBe("en");
    expect(transcribeSettings(form, false).settings?.language).toBeUndefined();
  });

  it("keeps the settings in the address, and never the audio", () => {
    const form = {
      ...defaultTranscribeForm(),
      model: "m",
      language: "es",
      source: "file" as const,
      voice: true,
      voiceModel: "mock-vad",
      silence: "1500",
      cleanup: true,
      cleanupModel: "g",
    };
    const params = transcribeParams(form);
    params.set("model", "m");
    expect(readTranscribeForm(params)).toEqual(form);
    expect(readTranscribeForm(new URLSearchParams("model=m"))).toBe(null);
  });

  it("shows the requests in Raw with the audio left out", () => {
    const settings = transcribeSettings(
      { ...defaultTranscribeForm(), model: "m", voice: true, voiceModel: "mock-vad" },
      true
    ).settings;
    const raw = JSON.parse(rawRequests(settings ?? ({} as never), long));
    expect(raw.chunk.config.model).toBe("mock-vad");
    expect(raw.chunk.input.data).toMatch(/^<base64 audio/);
    expect(raw.read.audio_options).toEqual({});
  });
});

describe("audio reader discovery", () => {
  it("offers Gemma-only deployments without including text-only or unknown generators", () => {
    expect(
      audioReaderChoices(
        [],
        [],
        [
          { name: "gemma", inputs: ["text", "audio"] },
          { name: "text", inputs: ["text"] },
          { name: "legacy-generator" },
        ]
      )
    ).toEqual([{ name: "gemma", forcedLanguage: false }]);
  });

  it("preserves legacy ASR and explicit capabilities across reader namespaces", () => {
    expect(
      audioReaderChoices(
        [{ name: "whisper" }, { name: "text-asr", inputs: ["text"] }],
        [
          { name: "audio-plan", inputs: ["audio"], audio_read: { forced_language: false } },
          { name: "legacy-ocr" },
        ],
        [
          { name: "whisper", inputs: ["audio"] },
          { name: "future", inputs: ["audio"], audio_read: { forced_language: true } },
        ]
      )
    ).toEqual([
      { name: "whisper", forcedLanguage: true },
      { name: "audio-plan", forcedLanguage: false },
      { name: "future", forcedLanguage: true },
    ]);
  });

  it("offers chunkers that take audio, and older ones named for voice detection", () => {
    expect(
      voiceDetectors([
        { name: "silero-vad" },
        { name: "semantic" },
        { name: "fixed", inputs: ["text", "audio"] },
        { name: "text-vad", inputs: ["text"] },
      ])
    ).toEqual(["silero-vad", "fixed"]);
  });
});

describe("transcription run", () => {
  beforeEach(() => {
    run.mockReset();
  });

  it("transcribes voice detection segments in server order and cleans each up", async () => {
    run.mockImplementation(async (_inference, path, body) => {
      const sent = body as Record<string, unknown>;
      if (path === "/chunk") {
        return {
          data: [
            { data: "b25l", start_time_ms: 100, end_time_ms: 900 },
            { data: "dHdv", start_time_ms: 1200, end_time_ms: 2200 },
          ],
        };
      }
      if (path === "/read") {
        return { model: "whisper", data: [{ text: sent.audio === "b25l" ? " um one " : "two" }] };
      }
      const messages = sent.messages as Array<{ content: string }>;
      return { choices: [{ message: { content: `clean ${messages[1]?.content}` } }] };
    });
    const progress: number[] = [];
    const settings = transcribeSettings(
      {
        ...defaultTranscribeForm(),
        model: "whisper",
        voice: true,
        voiceModel: "mock-vad",
        cleanup: true,
        cleanupModel: "g",
      },
      true
    ).settings;
    const result = await runTranscription(
      inference,
      settings ?? ({} as never),
      long,
      new AbortController().signal,
      (partial) => progress.push(partial.segments.filter((s) => s.status === "done").length)
    );
    expect(run.mock.calls.map((call) => call[1])).toEqual([
      "/chunk",
      "/read",
      "/generate",
      "/read",
      "/generate",
    ]);
    expect(result.split).toBe(true);
    expect(result.segments.map((s) => [s.heard, s.cleaned])).toEqual([
      ["um one", "clean um one"],
      ["two", "clean two"],
    ]);
    expect(progress).toContain(1);
    expect(transcriptText(result)).toBe("clean um one\nclean two");
    expect(result.took).not.toBeNull();
  });

  it("transcribes short audio whole with voice detection on", async () => {
    run.mockResolvedValue({ data: [{ text: "hello" }] });
    const settings = transcribeSettings(
      { ...defaultTranscribeForm(), model: "whisper", voice: true, voiceModel: "mock-vad" },
      true
    ).settings;
    const result = await runTranscription(
      inference,
      settings ?? ({} as never),
      { ...long, duration: 4 },
      new AbortController().signal,
      () => undefined
    );
    expect(run.mock.calls.map((call) => call[1])).toEqual(["/read"]);
    expect(result.segments[0]?.endMs).toBe(4000);
  });

  it("ends with the model's sentence when it reaches its output limit", async () => {
    run.mockResolvedValue({ data: [{ text: "half", status: "truncated" }] });
    const settings = transcribeSettings({ ...defaultTranscribeForm(), model: "m" }, true).settings;
    await expect(
      runTranscription(
        inference,
        settings ?? ({} as never),
        long,
        new AbortController().signal,
        () => undefined
      )
    ).rejects.toBeInstanceOf(TranscriptProblem);
  });

  it("keeps the text as heard when cleanup fails", async () => {
    run.mockImplementation(async (_inference, path) => {
      if (path === "/generate") throw Object.assign(new Error("no"), { body: "busy" });
      return { data: [{ text: "heard" }] };
    });
    const settings = transcribeSettings(
      { ...defaultTranscribeForm(), model: "m", cleanup: true, cleanupModel: "g" },
      true
    ).settings;
    const result = await runTranscription(
      inference,
      settings ?? ({} as never),
      long,
      new AbortController().signal,
      () => undefined
    );
    expect(result.segments[0]?.problem).toMatch(/Cleanup failed/);
    expect(transcriptText(result)).toBe("heard");
    expect(result.answers.cleanups).toEqual([{ error: "busy" }]);
  });

  it("marks the segments not yet transcribed as stopped", () => {
    const stopped = stopRun({
      settings: { model: "m", voice: null, cleanupModel: null },
      audioName: "a",
      split: true,
      segments: [
        { startMs: 0, endMs: 1, heard: "a", cleaned: null, status: "done" },
        { startMs: 1, endMs: 2, heard: null, cleaned: null, status: "transcribing" },
      ],
      answers: { reads: [], cleanups: [] },
      took: null,
      model: "m",
    });
    expect(stopped.segments.map((s) => s.status)).toEqual(["done", "stopped"]);
  });
});
