/**
 * Transcribe: a transcription model turns recorded or chosen audio into text.
 * Voice detection may split long audio at its pauses first, and a generator
 * may clean up each part's text after it, shown beside the text as heard.
 *
 * The audio stays in the page. The address holds the settings of a run.
 */

import type { ApiConnection } from "@/lib/api-request";
import { formatTime } from "@/lib/audio-utils";
import { MODEL_PARAM, runModel, type ToolFailureWords } from "@/lib/model-playground";
import { PLAYGROUND } from "@/lib/routes";

export const TRANSCRIBE_PATH = PLAYGROUND.transcribe;

/** Where the audio comes from. */
export type AudioSource = "mic" | "file";

export interface TranscribeForm {
  model: string;
  /** A language code such as "en", or empty to detect it. */
  language: string;
  source: AudioSource;
  /** Splits long audio at its pauses with a voice detection model. */
  voice: boolean;
  voiceModel: string;
  /** The four voice detection settings, as typed. */
  threshold: string;
  silence: string;
  speech: string;
  pad: string;
  /** Rewrites each part's text with a generator. */
  cleanup: boolean;
  cleanupModel: string;
}

export const VOICE_DEFAULTS = { threshold: "0.3", silence: "2000", speech: "500", pad: "200" };

export function defaultTranscribeForm(): TranscribeForm {
  return {
    model: "",
    language: "",
    source: "mic",
    voice: false,
    voiceModel: "",
    ...VOICE_DEFAULTS,
    cleanup: false,
    cleanupModel: "",
  };
}

/** The audio a run sends: recorded in the page or read from a file. */
export interface TranscribeAudio {
  name: string;
  /** The audio, base64 encoded. */
  base64: string;
  /** The address the page's player plays it from. */
  url: string;
  mimeType: string;
  size: number;
  /** Its length in seconds, once known. */
  duration: number | null;
}

/** Audio up to this long is transcribed whole, with voice detection on or off. */
export const SPLIT_AFTER_SECONDS = 30;

/** The voice detection settings a run sends. */
export interface VoiceSettings {
  model: string;
  threshold: number;
  min_silence_duration_ms: number;
  min_speech_duration_ms: number;
  speech_pad_ms: number;
}

/** What a run does with the audio: the request without the audio. */
export interface TranscribeSettings {
  model: string;
  /** Sent only to a model that takes a language. */
  language?: string;
  voice: VoiceSettings | null;
  cleanupModel: string | null;
}

function number(text: string, min: number, max: number): number | null {
  if (!text.trim()) return null;
  const value = Number(text);
  return Number.isFinite(value) && value >= min && value <= max ? value : null;
}

/** The ranges of the voice detection settings. */
export const VOICE_RANGES = {
  threshold: { min: 0, max: 1, step: 0.05 },
  silence: { min: 100, max: 10_000, step: 100 },
  speech: { min: 50, max: 5_000, step: 50 },
  pad: { min: 0, max: 2_000, step: 50 },
} as const;

/**
 * The settings the form holds, or what it still needs. `languageControl` is
 * false for a model that detects the language itself and takes none.
 */
export function transcribeSettings(
  form: TranscribeForm,
  languageControl: boolean
): { settings: TranscribeSettings | null; needs: string | null } {
  if (!form.model.trim()) return { settings: null, needs: "Choose a transcription model." };
  let voice: VoiceSettings | null = null;
  if (form.voice) {
    if (!form.voiceModel.trim()) {
      return { settings: null, needs: "Choose a voice detection model." };
    }
    const threshold = number(
      form.threshold,
      VOICE_RANGES.threshold.min,
      VOICE_RANGES.threshold.max
    );
    if (threshold === null) {
      return { settings: null, needs: "Enter a speech threshold from 0 to 1." };
    }
    const silence = number(form.silence, VOICE_RANGES.silence.min, VOICE_RANGES.silence.max);
    if (silence === null) {
      return { settings: null, needs: "Enter a shortest silence from 100 to 10000 ms." };
    }
    const speech = number(form.speech, VOICE_RANGES.speech.min, VOICE_RANGES.speech.max);
    if (speech === null) {
      return { settings: null, needs: "Enter a shortest speech from 50 to 5000 ms." };
    }
    const pad = number(form.pad, VOICE_RANGES.pad.min, VOICE_RANGES.pad.max);
    if (pad === null) {
      return { settings: null, needs: "Enter a speech padding from 0 to 2000 ms." };
    }
    voice = {
      model: form.voiceModel.trim(),
      threshold,
      min_silence_duration_ms: Math.round(silence),
      min_speech_duration_ms: Math.round(speech),
      speech_pad_ms: Math.round(pad),
    };
  }
  if (form.cleanup && !form.cleanupModel.trim()) {
    return { settings: null, needs: "Choose a cleanup model." };
  }
  const language = languageControl ? form.language.trim() : "";
  return {
    settings: {
      model: form.model.trim(),
      ...(language ? { language } : {}),
      voice,
      cleanupModel: form.cleanup ? form.cleanupModel.trim() : null,
    },
    needs: null,
  };
}

/** True when a run with these settings splits this audio at its pauses. */
export function splitsAudio(settings: TranscribeSettings, audio: TranscribeAudio): boolean {
  return settings.voice !== null && audio.duration !== null && audio.duration > SPLIT_AFTER_SECONDS;
}

// The address.

/**
 * The settings of a run, in the address. The audio is never in it: an
 * address loads the settings into the form, and the person gives the audio.
 */
export function transcribeParams(form: TranscribeForm): URLSearchParams {
  const params = new URLSearchParams();
  params.set("source", form.source);
  if (form.language.trim()) params.set("lang", form.language.trim());
  if (form.voice && form.voiceModel.trim()) {
    params.set("vad", form.voiceModel.trim());
    params.set("threshold", form.threshold);
    params.set("silence", form.silence);
    params.set("speech", form.speech);
    params.set("pad", form.pad);
  }
  if (form.cleanup && form.cleanupModel.trim()) params.set("cleanup", form.cleanupModel.trim());
  return params;
}

/** An address never holds a run: the audio is not in it. */
export function readTranscribeRun(): null {
  return null;
}

/** The settings an address holds, loaded into the form, or null when it holds none. */
export function readTranscribeForm(params: URLSearchParams): TranscribeForm | null {
  const source = params.get("source");
  if (source === null && !params.has("vad") && !params.has("cleanup") && !params.has("lang")) {
    return null;
  }
  const voiceModel = params.get("vad") ?? "";
  const cleanupModel = params.get("cleanup") ?? "";
  return {
    model: params.get(MODEL_PARAM) ?? "",
    language: params.get("lang") ?? "",
    source: source === "file" ? "file" : "mic",
    voice: !!voiceModel,
    voiceModel,
    threshold: params.get("threshold") ?? VOICE_DEFAULTS.threshold,
    silence: params.get("silence") ?? VOICE_DEFAULTS.silence,
    speech: params.get("speech") ?? VOICE_DEFAULTS.speech,
    pad: params.get("pad") ?? VOICE_DEFAULTS.pad,
    cleanup: !!cleanupModel,
    cleanupModel,
  };
}

// The models.

interface AudioReaderModel {
  name: string;
  inputs?: string[];
  audio_read?: { forced_language?: boolean };
}

/** A model that reads audio, and whether it takes a language. */
export interface AudioReader {
  name: string;
  forcedLanguage: boolean;
}

/**
 * The models that transcribe: transcribers, which read audio unless they say
 * otherwise, and readers and generators that say they take audio. A model
 * listed twice is offered once. A transcriber or reader takes a language
 * unless it says otherwise; a generator takes one only when it says so.
 */
export function audioReaderChoices(
  transcribers: readonly AudioReaderModel[],
  readers: readonly AudioReaderModel[],
  generators: readonly AudioReaderModel[]
): AudioReader[] {
  const choices = new Map<string, AudioReader>();
  for (const [models, legacyAudio, defaultLanguage] of [
    [transcribers, true, true],
    [readers, false, true],
    [generators, false, false],
  ] as const) {
    for (const model of models) {
      if (!(model.inputs?.includes("audio") ?? legacyAudio) || choices.has(model.name)) continue;
      choices.set(model.name, {
        name: model.name,
        forcedLanguage: model.audio_read?.forced_language ?? defaultLanguage,
      });
    }
  }
  return [...choices.values()];
}

/** The chunkers that split audio: those that say they take it, and older ones named for voice detection. */
export function voiceDetectors(chunkers: readonly { name: string; inputs?: string[] }[]): string[] {
  return chunkers
    .filter((model) =>
      model.inputs === undefined
        ? model.name.toLowerCase().includes("vad")
        : model.inputs.includes("audio")
    )
    .map((model) => model.name);
}

// Running.

/** One part of the audio, as it is transcribed. */
export interface TranscribeSegment {
  startMs: number;
  endMs: number;
  /** The text as the model heard it. */
  heard: string | null;
  /** The text after cleanup. */
  cleaned: string | null;
  status: "waiting" | "transcribing" | "cleaning" | "done" | "stopped";
  /** One sentence when the part was not transcribed or cleaned up in full. */
  problem?: string;
}

/** A run: its settings, its parts as they arrive, and the answers of the server. */
export interface TranscribeRun {
  settings: TranscribeSettings;
  audioName: string;
  /** True when voice detection split the audio. */
  split: boolean;
  segments: TranscribeSegment[];
  answers: { chunk?: unknown; reads: unknown[]; cleanups: unknown[] };
  /** How long the run took, in milliseconds, once it has ended. */
  took: number | null;
  /** The model the server says ran. */
  model: string;
}

interface ReadAnswer {
  model?: string;
  data?: Array<{ text?: string; status?: string }>;
}

interface ChunkAnswer {
  model?: string;
  data?: Array<{ data: string; mime_type?: string; start_time_ms?: number; end_time_ms?: number }>;
}

interface GenerateAnswer {
  choices?: Array<{ message?: { content?: string } }>;
}

/** What the cleanup model is asked to do with each part's text. */
export const CLEANUP_PROMPT =
  "You are a dictation cleanup assistant. Clean up the following transcribed speech. Remove filler words (um, uh, like, you know), fix grammar and punctuation, handle self-corrections (keep only the final version), and produce natural, well-formatted text. Output ONLY the cleaned text with no preamble or explanation.";

/** The read request for one part of the audio. */
export function readBody(settings: TranscribeSettings, audio: string) {
  return {
    audio,
    model: settings.model,
    audio_options: settings.language ? { language: settings.language } : {},
  };
}

/** The chunk request that finds the stretches of speech. */
export function chunkBody(voice: VoiceSettings, audio: TranscribeAudio) {
  return {
    input: { type: "media", data: audio.base64, mime_type: audio.mimeType },
    config: {
      model: voice.model,
      threshold: voice.threshold,
      audio: {
        vad: {
          min_silence_duration_ms: voice.min_silence_duration_ms,
          min_speech_duration_ms: voice.min_speech_duration_ms,
          speech_pad_ms: voice.speech_pad_ms,
        },
      },
    },
  };
}

/** The generate request that cleans up one part's text. */
export function cleanupBody(model: string, text: string) {
  return {
    model,
    messages: [
      { role: "system", content: CLEANUP_PROMPT },
      { role: "user", content: text },
    ],
    temperature: 0.3,
    max_tokens: 1024,
  };
}

/** A run that ended because the model could not give a whole transcript. */
export class TranscriptProblem extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TranscriptProblem";
  }
}

const TRUNCATED = "The transcript is incomplete: the model reached its output limit.";
const UNRESOLVED = "The model could not recognize this audio.";
const CLEANUP_FAILED = "Cleanup failed, so this segment shows the text as heard.";

function aborted(signal: AbortSignal): boolean {
  return signal.aborted;
}

/**
 * Transcribes audio: splits it at its pauses when voice detection is on and
 * the audio is long, then reads each part in order and cleans up its text.
 * `onProgress` is given the run each time a part changes.
 */
export async function runTranscription(
  inference: ApiConnection,
  settings: TranscribeSettings,
  audio: TranscribeAudio,
  signal: AbortSignal,
  onProgress: (run: TranscribeRun) => void
): Promise<TranscribeRun> {
  const started = performance.now();
  let run: TranscribeRun = {
    settings,
    audioName: audio.name,
    split: false,
    segments: [],
    answers: { reads: [], cleanups: [] },
    took: null,
    model: settings.model,
  };
  const update = (next: Partial<TranscribeRun>) => {
    run = { ...run, ...next };
    onProgress(run);
  };
  const updateSegment = (at: number, patch: Partial<TranscribeSegment>) => {
    update({
      segments: run.segments.map((segment, index) =>
        index === at ? { ...segment, ...patch } : segment
      ),
    });
  };

  let parts: Array<{ data: string; startMs: number; endMs: number }>;
  if (settings.voice && splitsAudio(settings, audio)) {
    const answer = await runModel<ChunkAnswer>(
      inference,
      "/chunk",
      chunkBody(settings.voice, audio),
      signal
    );
    parts = (answer?.data ?? []).map((chunk) => ({
      data: chunk.data,
      startMs: chunk.start_time_ms ?? 0,
      endMs: chunk.end_time_ms ?? 0,
    }));
    update({ split: true, answers: { ...run.answers, chunk: answer } });
  } else {
    parts = [{ data: audio.base64, startMs: 0, endMs: (audio.duration ?? 0) * 1000 }];
  }
  update({
    segments: parts.map((part) => ({
      startMs: part.startMs,
      endMs: part.endMs,
      heard: null,
      cleaned: null,
      status: "waiting",
    })),
  });

  for (const [at, part] of parts.entries()) {
    if (aborted(signal)) break;
    updateSegment(at, { status: "transcribing" });
    const read = await runModel<ReadAnswer>(
      inference,
      "/read",
      readBody(settings, part.data),
      signal
    );
    const item = read?.data?.[0];
    const heard = (item?.text ?? "").trim();
    update({
      answers: { ...run.answers, reads: [...run.answers.reads, read] },
      model: read?.model || run.model,
    });
    if (item?.status === "truncated" || item?.status === "unresolved") {
      const problem = item.status === "truncated" ? TRUNCATED : UNRESOLVED;
      updateSegment(at, { heard, status: "done", problem });
      throw new TranscriptProblem(problem);
    }
    if (!settings.cleanupModel || !heard) {
      updateSegment(at, { heard, status: "done" });
      continue;
    }
    updateSegment(at, { heard, status: "cleaning" });
    try {
      const cleaned = await runModel<GenerateAnswer>(
        inference,
        "/generate",
        cleanupBody(settings.cleanupModel, heard),
        signal
      );
      update({ answers: { ...run.answers, cleanups: [...run.answers.cleanups, cleaned] } });
      updateSegment(at, {
        cleaned: (cleaned?.choices?.[0]?.message?.content ?? "").trim(),
        status: "done",
      });
    } catch (error) {
      if (aborted(signal)) throw error;
      const body = (error as { body?: unknown }).body;
      update({
        answers: {
          ...run.answers,
          cleanups: [...run.answers.cleanups, { error: body ?? String(error) }],
        },
      });
      updateSegment(at, { status: "done", problem: CLEANUP_FAILED });
    }
  }
  update({ took: performance.now() - started });
  return run;
}

/** The parts not yet transcribed are marked stopped when a run is cancelled. */
export function stopRun(run: TranscribeRun): TranscribeRun {
  return {
    ...run,
    segments: run.segments.map((segment) =>
      segment.status === "done" ? segment : { ...segment, status: "stopped" }
    ),
  };
}

// The result.

/** The text a part shows: after cleanup when it was cleaned up, as heard otherwise. */
export function segmentText(segment: TranscribeSegment): string {
  return segment.cleaned || segment.heard || "";
}

/** The whole transcript: what "Copy transcript" copies. */
export function transcriptText(run: TranscribeRun): string {
  return run.segments
    .filter((segment) => segment.status === "done")
    .map(segmentText)
    .filter((text) => text)
    .join("\n");
}

/** Where a part starts and ends in the audio: "0:01.200 to 0:02.200". */
export function segmentRange(segment: TranscribeSegment): string | null {
  if (segment.endMs <= 0) return null;
  return `${formatTime(segment.startMs)} to ${formatTime(segment.endMs)}`;
}

/** The status a part shows. */
export function segmentStatus(segment: TranscribeSegment): {
  kind: "ok" | "info" | "neutral" | "warn";
  label: string;
} {
  if (segment.problem) return { kind: "warn", label: "Incomplete" };
  switch (segment.status) {
    case "waiting":
      return { kind: "neutral", label: "Waiting" };
    case "transcribing":
      return { kind: "info", label: "Transcribing" };
    case "cleaning":
      return { kind: "info", label: "Cleaning up" };
    case "stopped":
      return { kind: "neutral", label: "Stopped" };
    default:
      return { kind: "ok", label: "Done" };
  }
}

export function transcribeSummary(run: TranscribeRun): string {
  const count = run.segments.length;
  return `${count} ${count === 1 ? "segment" : "segments"} transcribed by ${run.model}.`;
}

/** A base64 value as Raw shows it: its size, in place of the data. */
function elided(base64: string): string {
  return `<base64 audio, ${Math.round((base64.length * 3) / 4 / 1024)} KB>`;
}

/** The requests a run sends, as Raw shows them, with the audio left out. */
export function rawRequests(settings: TranscribeSettings, audio: TranscribeAudio | null): string {
  const data = audio ? elided(audio.base64) : "<audio>";
  const split = audio !== null && settings.voice !== null && splitsAudio(settings, audio);
  const requests: Record<string, unknown> = {};
  if (split && settings.voice && audio) {
    const chunk = chunkBody(settings.voice, audio);
    requests.chunk = { ...chunk, input: { ...chunk.input, data } };
  }
  requests.read = readBody(settings, split ? "<each segment's audio>" : data);
  if (settings.cleanupModel) {
    requests.generate = cleanupBody(settings.cleanupModel, "<each segment's text as heard>");
  }
  return JSON.stringify(requests, null, 2);
}

/** The server's answers of a run, as Raw shows them, with the audio of each segment left out. */
export function rawAnswers(run: TranscribeRun): string {
  const chunk = run.answers.chunk as ChunkAnswer | undefined;
  return JSON.stringify(
    {
      ...(chunk
        ? {
            chunk: {
              ...chunk,
              data: (chunk.data ?? []).map((part) => ({ ...part, data: elided(part.data) })),
            },
          }
        : {}),
      reads: run.answers.reads,
      ...(run.answers.cleanups.length > 0 ? { generations: run.answers.cleanups } : {}),
    },
    null,
    2
  );
}

// Sentences.

export const TRANSCRIBE_DESCRIPTION =
  "Record or choose audio and turn it into text with a transcription model.";
export const TRANSCRIBE_BEFORE =
  "Transcribing shows the text of each segment as it arrives, beside its text after cleanup when cleanup is on.";
export const TRANSCRIBE_EMPTY = "Voice detection found no speech in the audio.";
export const TRANSCRIBE_FAILURE: ToolFailureWords = {
  check: "the audio, the language and the models",
  failed: "The audio could not be transcribed",
};
export const TRANSCRIBE_VIEWS = [{ value: "text", label: "Text" }] as const;
