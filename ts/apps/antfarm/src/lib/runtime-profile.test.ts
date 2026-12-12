import { describe, expect, it } from "vitest";
import {
  deviceForm,
  deviceIsEmpty,
  EMPTY_MEASUREMENT,
  emptyModelProfile,
  MEASUREMENT_RULE,
  measurementForms,
  modelKeyName,
  modelProfileKey,
  modelProfileSchema,
  parseDeviceForm,
  parseMeasurementForms,
  profileAxes,
  profileChart,
  readRuntimeProfile,
  runtimeProfilePath,
  runtimeProfileStorageKey,
} from "./runtime-profile";

describe("runtime profiles", () => {
  it("does not treat missing measurements as zero scores", () => {
    expect(
      profileAxes({ name: "", chip: "" }, emptyModelProfile).every(
        (axis) => axis.score === undefined
      )
    ).toBe(true);
    const axes = profileAxes(
      { name: "", chip: "", memoryGB: 16 },
      { ...emptyModelProfile, qualityPercent: 0, peakMemoryGB: 8 }
    );
    expect(axes[0].score).toBe(0);
    expect(axes[3].score).toBe(0.5);
    expect(axes[1].score).toBeUndefined();
  });

  it("caps chart values without changing displayed measurements", () => {
    const axes = profileAxes(
      { name: "", chip: "", memoryGB: 16 },
      { ...emptyModelProfile, decodeTokensPerSecond: 150, peakMemoryGB: 20 }
    );
    expect(axes[1].score).toBe(1);
    expect(axes[1].value).toBe("150 tok/s");
    expect(axes[3].score).toBe(0);
  });

  it("requires configured RAM to compute headroom", () => {
    expect(
      profileAxes({ name: "", chip: "" }, { ...emptyModelProfile, peakMemoryGB: 8 })[3].score
    ).toBeUndefined();
  });

  it("rejects invalid measurements and recovers from corrupt browser storage", () => {
    for (const value of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(
        modelProfileSchema.safeParse({ ...emptyModelProfile, decodeTokensPerSecond: value }).success
      ).toBe(false);
    }
    expect(
      modelProfileSchema.safeParse({ ...emptyModelProfile, qualityPercent: 101 }).success
    ).toBe(false);
    for (const raw of [
      null,
      "bad json",
      '{"version":2}',
      '{"version":1,"device":{},"models":{}}',
    ]) {
      expect(readRuntimeProfile(raw).models).toEqual({});
    }
  });
});

describe("the profile as its pages read it", () => {
  const profile = {
    version: 1 as const,
    device: { name: "Laptop", chip: "M4", memoryGB: 32 },
    models: {
      '["generator","acme/chat"]': {
        quantization: "Q4",
        qualityPercent: 80,
        decodeTokensPerSecond: 50,
        peakMemoryGB: 8,
        notes: "",
      },
    },
  };

  it("keeps a connection's profile under the key the addresses and the connection make", () => {
    expect(runtimeProfileStorageKey("/db/v1", "", "local-inference")).toBe(
      'antfarm-runtime-profile:["[\\"/db/v1\\",\\"\\"]","local-inference"]'
    );
  });

  it("names a model's measurements by its type and its name", () => {
    expect(modelProfileKey({ type: "generator", source: "acme/chat" })).toBe(
      '["generator","acme/chat"]'
    );
    expect(modelKeyName('["generator","acme/chat"]')).toBe("acme/chat");
    expect(modelKeyName("not json")).toBe("not json");
  });

  it("turns a profile into the form and back", () => {
    const forms = measurementForms(profile);
    expect(forms[0]).toMatchObject({ model: '["generator","acme/chat"]', qualityPercent: "80" });
    expect(parseMeasurementForms(forms).models).toEqual(profile.models);
    expect(parseDeviceForm(deviceForm(profile.device)).device).toEqual(profile.device);
  });

  it("refuses a measurement with no model, a model measured twice and a value out of range", () => {
    expect(parseMeasurementForms([EMPTY_MEASUREMENT]).problem).toMatch(/Choose the model/);
    const one = { ...EMPTY_MEASUREMENT, model: "a" };
    expect(parseMeasurementForms([one, one]).problem).toMatch(/once/);
    expect(parseMeasurementForms([{ ...one, qualityPercent: "140" }]).problem).toBe(
      MEASUREMENT_RULE
    );
    expect(parseDeviceForm({ ...deviceForm(profile.device), memoryGB: "-1" }).problem).toMatch(
      /above zero/
    );
  });

  it("draws each measurement as a percentage of its scale, and leaves out what was not measured", () => {
    const chart = profileChart(profile, modelKeyName);
    expect(chart.labels).toEqual(["acme/chat"]);
    expect(Object.fromEntries(chart.series.map((series) => [series.name, series.values]))).toEqual({
      Quality: [80],
      Decode: [50],
      Context: [null],
      "Memory headroom": [75],
      Prefill: [null],
    });
  });

  it("knows a device with nothing entered", () => {
    expect(deviceIsEmpty({ name: "", chip: "" })).toBe(true);
    expect(deviceIsEmpty(profile.device)).toBe(false);
  });

  it("addresses the profile of a connection", () => {
    expect(runtimeProfilePath()).toBe("/runtime-profile");
    expect(runtimeProfilePath("open ai", "settings")).toBe(
      "/runtime-profile/settings?connection=open%20ai"
    );
  });
});
