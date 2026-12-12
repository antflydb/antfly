/**
 * Read image: a reader reads images a person adds, and the page shows the
 * text, the fields and the regions it found in each, with the regions drawn
 * over the image they came from.
 *
 * The images are not kept in the address. The address holds the reader and
 * its settings, and how many images were read: an address opened again loads
 * the settings and runs nothing until images are added.
 */

import type { ApiConnection } from "@/lib/api-request";
import { ApiRequestError } from "@/lib/api-request";
import {
  MODEL_PARAM,
  type ModelRun,
  type ToolFailureWords,
  timedRun,
} from "@/lib/model-playground";
import { PLAYGROUND } from "@/lib/routes";

export const READ_PATH = PLAYGROUND.read;

/** The reader that runs Apple's Vision text recognition on this server, offered beside the models. */
export const APPLE_OCR_READER = "apple-vision-ocr";
export const APPLE_OCR_NAME = "Apple Vision OCR";
/** The image types Apple Vision OCR reads. */
export const APPLE_OCR_TYPES = ["image/png", "image/jpeg"];

/** One image added to the request. */
export interface ReadImage {
  id: string;
  name: string;
  type: string;
  /** The image as a data URI, as the request sends it. */
  dataUri: string;
  /** Its size in pixels. */
  width: number;
  height: number;
}

export type RecognitionLevel = "accurate" | "fast";

export interface ReadForm {
  model: string;
  prompt: string;
  /** The most tokens the reader writes, as typed. Empty for the reader's own limit. */
  maxTokens: string;
  /** Apple Vision OCR: how carefully it reads. */
  level: RecognitionLevel;
  /** Apple Vision OCR: the languages it reads, as comma separated codes. */
  languages: string;
  /** How many images the form holds. The address keeps it, since it cannot keep the images. */
  images: number;
}

export function defaultReadForm(): ReadForm {
  return { model: "", prompt: "", maxTokens: "", level: "accurate", languages: "en-US", images: 0 };
}

/** The prompts the page fills in for a reader that needs one, and empties for one that does not. */
const AUTO_PROMPTS = ["", "<s_cord-v2>", "<OCR>"];

/**
 * The prompt a reader starts with: Donut reads receipts after "<s_cord-v2>",
 * Florence reads text after "<OCR>". A prompt the person wrote is kept.
 */
export function autoPrompt(model: string, prompt: string): string {
  if (!AUTO_PROMPTS.includes(prompt)) return prompt;
  const name = model.toLowerCase();
  if (name.includes("donut")) return "<s_cord-v2>";
  if (name.includes("florence")) return "<OCR>";
  return "";
}

// The sample.

export const READ_SAMPLE = {
  name: "Sample invoice",
  description: "An invoice with a number, a date, two items and a total.",
};

/** Draws the sample invoice, an image of 600 by 300 pixels. */
export function sampleInvoice(): ReadImage | null {
  const canvas = document.createElement("canvas");
  canvas.width = 600;
  canvas.height = 300;
  const context = canvas.getContext("2d");
  if (!context) return null;
  // The invoice is printed in ink on paper, whatever the console's theme.
  context.fillStyle = "white";
  context.fillRect(0, 0, 600, 300);
  context.fillStyle = "black";
  context.font = "bold 28px sans-serif";
  context.fillText("INVOICE", 40, 50);
  context.font = "16px sans-serif";
  context.fillStyle = "dimgray";
  context.fillText("Invoice #12345", 40, 90);
  context.fillText("Date: 2024-01-15", 40, 115);
  context.fillText("Bill To: Acme Corp", 40, 140);
  context.font = "14px monospace";
  context.fillText("Item                   Qty    Price", 40, 180);
  context.fillText("Widget A                 2   $25.00", 40, 215);
  context.fillText("Widget B                 1   $49.00", 40, 235);
  context.font = "bold 18px sans-serif";
  context.fillStyle = "black";
  context.fillText("Total: $99.00", 40, 275);
  context.strokeStyle = "silver";
  context.lineWidth = 2;
  context.strokeRect(1, 1, 598, 298);
  return {
    id: readImageId(),
    name: "sample-invoice.png",
    type: "image/png",
    dataUri: canvas.toDataURL("image/png"),
    width: 600,
    height: 300,
  };
}

let imageCount = 0;
const LOAD = Date.now().toString(36);
function readImageId(): string {
  imageCount += 1;
  return `image-${LOAD}-${imageCount}`;
}

/** Reads a file the person chose into an image of the request, or null when it is not an image. */
export function readImageFile(file: File): Promise<ReadImage | null> {
  if (!file.type.startsWith("image/")) return Promise.resolve(null);
  return new Promise((resolve) => {
    const reader = new FileReader();
    reader.onerror = () => resolve(null);
    reader.onload = () => {
      const dataUri = typeof reader.result === "string" ? reader.result : "";
      const image = new Image();
      image.onerror = () => resolve(null);
      image.onload = () =>
        resolve({
          id: readImageId(),
          name: file.name,
          type: file.type,
          dataUri,
          width: image.naturalWidth,
          height: image.naturalHeight,
        });
      image.src = dataUri;
    };
    reader.readAsDataURL(file);
  });
}

/** An image's size, as the list of images shows it: "600 × 300 px, 12.3 KB". */
export function imageSize(image: ReadImage): string {
  const comma = image.dataUri.indexOf(",");
  const bytes = Math.floor(((image.dataUri.length - comma - 1) * 3) / 4);
  const size =
    bytes < 1024
      ? `${bytes} B`
      : bytes < 1024 * 1024
        ? `${(bytes / 1024).toFixed(1)} KB`
        : `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  return `${image.width} × ${image.height} px, ${size}`;
}

// The request.

/** What a run asks: where it is sent, and its body with each image named by its ID. */
export interface ReadAsked {
  path: string;
  body: Record<string, unknown>;
  images: string[];
}

/**
 * The request the form holds with these images, or what it still needs. A
 * reader of the connection takes the prompt and the most tokens; Apple Vision
 * OCR takes how carefully it reads and its languages.
 */
export function readRequest(
  form: ReadForm,
  images: ReadImage[],
  appleOcr: { available: boolean }
): { request: ReadAsked | null; needs: string | null } {
  const model = form.model.trim();
  if (!model) return { request: null, needs: "Choose a reader." };
  if (images.length === 0) return { request: null, needs: "Add at least one image." };
  const ids = images.map((image) => image.id);
  if (model === APPLE_OCR_READER) {
    if (!appleOcr.available) {
      return {
        request: null,
        needs: `${APPLE_OCR_NAME} runs only on the inference server of this instance, on a Mac.`,
      };
    }
    if (images.some((image) => !APPLE_OCR_TYPES.includes(image.type))) {
      return {
        request: null,
        needs: `${APPLE_OCR_NAME} reads PNG and JPEG images. Remove the others, or choose another reader.`,
      };
    }
    const languages = form.languages
      .split(",")
      .map((language) => language.trim())
      .filter(Boolean);
    if (languages.length === 0) return { request: null, needs: "Enter at least one language." };
    return {
      request: {
        path: "/_antfarm/readers/apple",
        body: { recognition_level: form.level, recognition_languages: languages },
        images: ids,
      },
      needs: null,
    };
  }
  const body: Record<string, unknown> = { model };
  if (form.prompt.trim()) body.prompt = form.prompt.trim();
  if (form.maxTokens.trim()) {
    const most = Number(form.maxTokens.trim());
    if (!Number.isInteger(most) || most < 1) {
      return { request: null, needs: "Enter max tokens as a whole number above 0." };
    }
    body.max_tokens = most;
  }
  return { request: { path: "/read", body, images: ids }, needs: null };
}

/** The body a run sends: the request's own, with the images as data URIs. */
export function readBody(asked: ReadAsked, images: ReadImage[]): Record<string, unknown> {
  return { images: images.map((image) => ({ url: image.dataUri })), ...asked.body };
}

/**
 * The request as "Raw" shows it. Each image stands in as its name and size,
 * since an image sent as a data URI is too long to read.
 */
export function readRawRequest(asked: ReadAsked, images: ReadImage[]): string {
  const named = new Map(images.map((image) => [image.id, image]));
  return JSON.stringify(
    {
      images: asked.images.map((id) => {
        const image = named.get(id);
        return { url: image ? `data URI of ${image.name}, ${imageSize(image)}` : id };
      }),
      ...asked.body,
    },
    null,
    2
  );
}

// The address.

/** Parameters an older address held the prompt in. They are not read, and are taken out of the address. */
export const READ_OLD_PARAMS = ["prompt"];

/**
 * The settings of a run, in the address. The images and the prompt are never
 * in it: the prompt stays in the form and its draft.
 */
export function readParams(form: ReadForm): URLSearchParams {
  const params = new URLSearchParams();
  if (form.model === APPLE_OCR_READER) {
    params.set("level", form.level);
    params.set("lang", form.languages);
  } else if (form.maxTokens) {
    params.set("max", form.maxTokens);
  }
  params.set("images", `${form.images}`);
  return params;
}

/**
 * The settings of the run an address holds, or null when it holds none. The
 * address of a run names how many images it read. The prompt is the one of
 * `held`, or the one the reader starts with when no form is held or it holds
 * a prompt the page filled in.
 */
export function readReadForm(params: URLSearchParams, held: ReadForm | null): ReadForm | null {
  const images = Number(params.get("images"));
  if (!params.has("images") || !Number.isInteger(images) || images < 1) return null;
  const initial = defaultReadForm();
  const model = params.get(MODEL_PARAM) ?? "";
  return {
    model,
    prompt: autoPrompt(model, held?.prompt ?? ""),
    maxTokens: params.get("max") ?? "",
    level: params.get("level") === "fast" ? "fast" : "accurate",
    languages: params.get("lang") ?? initial.languages,
    images,
  };
}

/** The address parameter that names the image shown, from 1. */
export const IMAGE_PARAM = "image";

// Running.

export interface TextRegion {
  text: string;
  /** The region's corners, [x1, y1, x2, y2], in pixels of the image. */
  bbox?: number[] | null;
  confidence?: number;
  label?: string;
}

export interface ReadResult {
  index: number;
  text?: string;
  fields?: Record<string, unknown> | null;
  regions?: TextRegion[] | null;
  status?: string;
}

export interface ReadResponse {
  model?: string;
  data: ReadResult[];
  usage?: { completion_tokens?: number };
}

/** A run with the images it read, so its result stays whole when the images change. */
export type ReadRun = ModelRun<ReadAsked, ReadResponse> & { images: ReadImage[] };

export async function runReadTool(
  inference: ApiConnection,
  asked: ReadAsked,
  images: ReadImage[],
  signal?: AbortSignal
): Promise<ReadRun> {
  const run = await timedRun<Record<string, unknown>, ReadResponse>(
    inference,
    asked.path,
    readBody(asked, images),
    signal
  );
  if (!Array.isArray(run.answer?.data)) {
    throw new ApiRequestError("The reader answered without results.", 502, run.answer);
  }
  return { sent: asked, answer: run.answer, took: run.took, images };
}

// The result.

/** The result for the image at an index, wherever the server put it in its list. */
export function findIndexedResult<Result extends { index: number }>(
  results: readonly Result[],
  index: number
): Result | null {
  return results.find((result) => result.index === index) ?? null;
}

/** The fields of a result as rows, each value as text. */
export function readFields(result: ReadResult | null): Array<{ name: string; value: string }> {
  return Object.entries(result?.fields ?? {}).map(([name, value]) => ({
    name,
    value: typeof value === "string" ? value : JSON.stringify(value),
  }));
}

/** What a run found besides text, so its views can be offered. */
export function readFound(run: ReadRun): { fields: boolean; regions: boolean } {
  return {
    fields: run.answer.data.some((result) => Object.keys(result.fields ?? {}).length > 0),
    regions: run.answer.data.some((result) => (result.regions ?? []).length > 0),
  };
}

/** True when the reader found nothing in any image. */
export function readNothing(run: ReadRun): boolean {
  return run.answer.data.every(
    (result) =>
      !result.text?.trim() &&
      (result.regions ?? []).length === 0 &&
      Object.keys(result.fields ?? {}).length === 0
  );
}

/** A region's box as shares of the image, in percent, or null when it has no box. */
export function regionBox(
  region: TextRegion,
  image: { width: number; height: number }
): { left: number; top: number; width: number; height: number } | null {
  const box = region.bbox;
  if (!box || box.length < 4 || !image.width || !image.height) return null;
  const [x1, y1, x2, y2] = box as [number, number, number, number];
  if (![x1, y1, x2, y2].every(Number.isFinite) || x2 < x1 || y2 < y1) return null;
  return {
    left: (x1 / image.width) * 100,
    top: (y1 / image.height) * 100,
    width: ((x2 - x1) / image.width) * 100,
    height: ((y2 - y1) / image.height) * 100,
  };
}

/** A region's box as the table shows it: "39, 29 to 157, 54". */
export function formatBox(region: TextRegion): string {
  const box = region.bbox;
  if (!box || box.length < 4) return "None";
  const [x1, y1, x2, y2] = box.map((value) => Math.round(value));
  return `${x1}, ${y1} to ${x2}, ${y2}`;
}

export function readSummary(run: ReadRun, model: string): string {
  const count = run.images.length;
  return `${count} ${count === 1 ? "image" : "images"} read by ${model}.`;
}

// Sentences.

export const READ_DESCRIPTION =
  "Read the text in images with a reader, and see the fields and regions it finds.";
export const READ_BEFORE =
  "Reading shows the text the reader finds in each image, with its fields and the regions it read.";
export const READ_EMPTY = "The reader found no text in these images.";
export const READ_IMAGE_EMPTY = "The reader found no text in this image.";
export const READ_FAILURE: ToolFailureWords = {
  check: "the images, the reader and its settings",
  failed: "The images could not be read",
};

/** The sentence for an address that holds the settings of a run and not its images. */
export function readImagesMissing(count: number): string {
  return `This address holds the settings of a read of ${count} ${count === 1 ? "image" : "images"}. Images are not kept in the address: add them, and read them again.`;
}

export const READ_VIEWS = [
  { value: "text", label: "Text" },
  { value: "fields", label: "Fields" },
  { value: "regions", label: "Regions" },
] as const;
