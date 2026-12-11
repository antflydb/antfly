import { z } from "zod";
import { RUNTIME_PROFILE_PATH, RUNTIME_PROFILE_SETTINGS_PATH } from "@/lib/routes";

const optionalNumber = z.number().finite().positive().optional();
export const deviceProfileSchema = z.object({
  name: z.string().trim().max(120),
  chip: z.string().trim().max(120),
  cpuCores: optionalNumber,
  memoryGB: optionalNumber,
  bandwidthGBs: optionalNumber,
});
export const modelProfileSchema = z.object({
  quantization: z.string().trim().max(80),
  qualityPercent: z.number().finite().min(0).max(100).optional(),
  decodeTokensPerSecond: optionalNumber,
  prefillTokensPerSecond: optionalNumber,
  peakMemoryGB: optionalNumber,
  contextTokens: optionalNumber,
  notes: z.string().trim().max(1000),
});
export const runtimeProfileSchema = z.object({
  version: z.literal(1),
  device: deviceProfileSchema,
  models: z.record(z.string(), modelProfileSchema),
});
export type DeviceProfile = z.infer<typeof deviceProfileSchema>;
export type ModelProfile = z.infer<typeof modelProfileSchema>;
export type RuntimeProfile = z.infer<typeof runtimeProfileSchema>;
export const emptyDevice: DeviceProfile = { name: "", chip: "" };
export const emptyModelProfile: ModelProfile = { quantization: "", notes: "" };

export function readRuntimeProfile(raw: string | null): RuntimeProfile {
  try {
    return runtimeProfileSchema.parse(JSON.parse(raw ?? ""));
  } catch {
    return { version: 1, device: { ...emptyDevice }, models: {} };
  }
}

export interface ProfileAxis {
  label: string;
  value: string;
  score: number | undefined;
  scale: string;
}

export function profileAxes(device: DeviceProfile, profile: ModelProfile): ProfileAxis[] {
  const normalized = (value: number | undefined, target: number) =>
    value === undefined ? undefined : Math.min(1, Math.max(0, value / target));
  return [
    {
      label: "Quality",
      value: profile.qualityPercent === undefined ? "Not recorded" : `${profile.qualityPercent}%`,
      score: normalized(profile.qualityPercent, 100),
      scale: "Evaluation score · 100%",
    },
    {
      label: "Decode",
      value:
        profile.decodeTokensPerSecond === undefined
          ? "Not recorded"
          : `${profile.decodeTokensPerSecond} tok/s`,
      score: normalized(profile.decodeTokensPerSecond, 100),
      scale: "100 tok/s",
    },
    {
      label: "Context",
      value:
        profile.contextTokens === undefined
          ? "Not recorded"
          : `${profile.contextTokens.toLocaleString()} tokens`,
      score: normalized(profile.contextTokens, 131072),
      scale: "131,072 tokens",
    },
    {
      label: "Memory headroom",
      value:
        profile.peakMemoryGB === undefined ? "Not recorded" : `${profile.peakMemoryGB} GB peak`,
      score:
        profile.peakMemoryGB !== undefined && device.memoryGB !== undefined
          ? Math.max(0, 1 - profile.peakMemoryGB / device.memoryGB)
          : undefined,
      scale: "Free fraction of configured RAM · not an admission check",
    },
    {
      label: "Prefill",
      value:
        profile.prefillTokensPerSecond === undefined
          ? "Not recorded"
          : `${profile.prefillTokensPerSecond} tok/s`,
      score: normalized(profile.prefillTokensPerSecond, 1000),
      scale: "1,000 tok/s",
    },
  ];
}

// The profile as its pages read it.

/** The key a connection's profile is kept under in this browser's storage. */
export function runtimeProfileStorageKey(
  apiUrl: string,
  inferenceApiUrl: string,
  connection: string
): string {
  return `antfarm-runtime-profile:${JSON.stringify([JSON.stringify([apiUrl, inferenceApiUrl]), connection])}`;
}

export function runtimeProfileQueryKey(storageKey: string) {
  return ["browser", "runtime-profile", storageKey] as const;
}

/** The profile this browser keeps under a key. A profile that cannot be read is an empty one. */
export function loadRuntimeProfile(storageKey: string): RuntimeProfile {
  try {
    return readRuntimeProfile(localStorage.getItem(storageKey));
  } catch {
    return readRuntimeProfile(null);
  }
}

/** Writes a profile. It throws when the browser's storage cannot be written. */
export function storeRuntimeProfile(storageKey: string, profile: RuntimeProfile): void {
  localStorage.setItem(storageKey, JSON.stringify(profile));
}

/** The key a model's measurements are kept under in a profile. */
export function modelProfileKey(model: { type: string; source: string }): string {
  return JSON.stringify([model.type, model.source]);
}

/** True for a device with nothing entered. */
export function deviceIsEmpty(device: DeviceProfile): boolean {
  return (
    device.name === "" &&
    device.chip === "" &&
    device.cpuCores === undefined &&
    device.memoryGB === undefined &&
    device.bandwidthGBs === undefined
  );
}

// The settings form.

/** The device as the form holds it: every field as text. */
export interface DeviceForm {
  name: string;
  chip: string;
  cpuCores: string;
  memoryGB: string;
  bandwidthGBs: string;
}

/** One model's measurements as the form holds them. */
export interface MeasurementForm {
  /** The model the measurements are of, as `modelProfileKey` names it, or empty. */
  model: string;
  quantization: string;
  qualityPercent: string;
  decodeTokensPerSecond: string;
  prefillTokensPerSecond: string;
  peakMemoryGB: string;
  contextTokens: string;
  notes: string;
}

const text = (value: number | undefined) => (value === undefined ? "" : String(value));

export function deviceForm(device: DeviceProfile): DeviceForm {
  return {
    name: device.name,
    chip: device.chip,
    cpuCores: text(device.cpuCores),
    memoryGB: text(device.memoryGB),
    bandwidthGBs: text(device.bandwidthGBs),
  };
}

export function measurementForms(profile: RuntimeProfile): MeasurementForm[] {
  return Object.entries(profile.models).map(([model, measured]) => ({
    model,
    quantization: measured.quantization,
    qualityPercent: text(measured.qualityPercent),
    decodeTokensPerSecond: text(measured.decodeTokensPerSecond),
    prefillTokensPerSecond: text(measured.prefillTokensPerSecond),
    peakMemoryGB: text(measured.peakMemoryGB),
    contextTokens: text(measured.contextTokens),
    notes: measured.notes,
  }));
}

export const EMPTY_MEASUREMENT: MeasurementForm = {
  model: "",
  quantization: "",
  qualityPercent: "",
  decodeTokensPerSecond: "",
  prefillTokensPerSecond: "",
  peakMemoryGB: "",
  contextTokens: "",
  notes: "",
};

const number = (value: string) => (value.trim() === "" ? undefined : Number(value));

export const MEASUREMENT_RULE =
  "A measurement is a number above zero, and an evaluation score is from 0 to 100.";

/** The device a form holds, or the reason it cannot be saved. */
export function parseDeviceForm(
  form: DeviceForm
): { device: DeviceProfile; problem?: never } | { problem: string; device?: never } {
  const parsed = deviceProfileSchema.safeParse({
    name: form.name,
    chip: form.chip,
    cpuCores: number(form.cpuCores),
    memoryGB: number(form.memoryGB),
    bandwidthGBs: number(form.bandwidthGBs),
  });
  return parsed.success
    ? { device: parsed.data }
    : { problem: "Cores, memory and bandwidth are numbers above zero." };
}

/** The measurements a form holds, by model, or the reason they cannot be saved. */
export function parseMeasurementForms(
  forms: MeasurementForm[]
): { models: Record<string, ModelProfile>; problem?: never } | { problem: string; models?: never } {
  const models: Record<string, ModelProfile> = {};
  for (const form of forms) {
    if (!form.model) return { problem: "Choose the model of each measurement." };
    if (models[form.model]) return { problem: "Each model is measured once." };
    const parsed = modelProfileSchema.safeParse({
      quantization: form.quantization,
      qualityPercent: number(form.qualityPercent),
      decodeTokensPerSecond: number(form.decodeTokensPerSecond),
      prefillTokensPerSecond: number(form.prefillTokensPerSecond),
      peakMemoryGB: number(form.peakMemoryGB),
      contextTokens: number(form.contextTokens),
      notes: form.notes,
    });
    if (!parsed.success) return { problem: MEASUREMENT_RULE };
    models[form.model] = parsed.data;
  }
  return { models };
}

// The chart.

/** What the chart compares, each as a share of its scale. */
export const PROFILE_SCALES = [
  { name: "Quality", scale: "an evaluation score of 100%" },
  { name: "Decode", scale: "100 tokens per second" },
  { name: "Context", scale: "131,072 tokens" },
  { name: "Memory headroom", scale: "all of the device's memory free" },
  { name: "Prefill", scale: "1,000 tokens per second" },
] as const;

export interface ProfileChart {
  /** The measured models, by name. */
  labels: string[];
  /** One series per scale, with a value from 0 to 100 per model, or null where nothing was measured. */
  series: Array<{ name: string; values: Array<number | null> }>;
}

/** The measured models as one chart: each measurement as a percentage of its scale. */
export function profileChart(
  profile: RuntimeProfile,
  nameOf: (modelKey: string) => string
): ProfileChart {
  const measured = Object.entries(profile.models);
  const axes = measured.map(([, model]) => profileAxes(profile.device, model));
  return {
    labels: measured.map(([key]) => nameOf(key)),
    series: PROFILE_SCALES.map((scale) => ({
      name: scale.name,
      values: axes.map((modelAxes) => {
        const score = modelAxes.find((axis) => axis.label === scale.name)?.score;
        return score === undefined ? null : Math.round(score * 100);
      }),
    })),
  };
}

/** The name a profile's model key reads as when the model is no longer listed. */
export function modelKeyName(modelKey: string): string {
  try {
    const [, source] = JSON.parse(modelKey) as [string, string];
    return typeof source === "string" ? source : modelKey;
  } catch {
    return modelKey;
  }
}

// Sentences.

export const RUNTIME_PROFILE_DESCRIPTION =
  "What you measured of the models of one connection on the device that runs them. It is kept in this browser, and Antfly supplies none of the values.";
export const STORAGE_UNAVAILABLE =
  "This browser's storage could not be written. Allow storage for this site, then save again.";

// Addresses.

/** Runtime profile, or its settings, for one connection. The first connection is not named. */
export function runtimeProfilePath(
  connection?: string,
  page: "detail" | "settings" = "detail"
): string {
  const path = page === "settings" ? RUNTIME_PROFILE_SETTINGS_PATH : RUNTIME_PROFILE_PATH;
  return connection ? `${path}?connection=${encodeURIComponent(connection)}` : path;
}
