import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Transcribe, end to end. The API is mocked: the transcription model answers
 * with the size of the audio it was sent, and the cleanup model with the text
 * in capitals.
 */

const transcribers = [
  { name: "mock-transcriber", inputs: ["audio"] },
  { name: "mock-transcriber-second", inputs: ["audio"] },
];

function heard(body: Record<string, unknown>) {
  return {
    object: "list",
    model: body.model,
    data: [{ object: "read", index: 0, status: "complete", text: `heard ${body.model}` }],
  };
}

async function chooseFile(page: Page, name = "speech.wav") {
  await content(page).getByRole("radio", { name: "File" }).click();
  await page.locator('input[type="file"][accept="audio/*"]').setInputFiles({
    name,
    mimeType: "audio/wav",
    buffer: Buffer.from("RIFFmockWAVE"),
  });
  await expect(content(page).locator("audio")).toBeVisible();
}

const run = (page: Page) =>
  content(page).getByRole("button", { name: "Transcribe audio", exact: true });

test("Transcribe reads a file, keeps its settings in the address and resets", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { transcribers },
    operations: { read: (body, route) => route.fulfill({ json: heard(body) }) },
  });
  await page.goto("/playground/transcribe");
  await expect(content(page).getByRole("heading", { level: 1, name: "Transcribe" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Load sample" })).toHaveCount(0);
  await expect(content(page).getByRole("button", { name: "Record audio" })).toBeVisible();
  await expect(run(page)).toBeDisabled();

  await chooseFile(page);
  await content(page).getByRole("textbox", { name: "Language" }).fill("en");
  // Raw shows the request before it is sent, with the audio left out.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText(
    '"language": "en"'
  );
  await content(page).getByRole("radio", { name: "Text" }).click();
  await run(page).click();

  const segments = content(page).getByRole("list", { name: "Segments" }).getByRole("listitem");
  await expect(segments).toHaveCount(1);
  await expect(segments.first()).toContainText("heard mock-transcriber");
  await expect(segments.first()).toContainText("Done");
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body).toMatchObject({
    model: "mock-transcriber",
    audio: Buffer.from("RIFFmockWAVE").toString("base64"),
    audio_options: { language: "en" },
  });
  await expect(content(page).getByRole("button", { name: "Copy transcript" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Copy segment 1" })).toBeVisible();
  await expect(page).toHaveURL(/model=mock-transcriber/);
  await expect(page).toHaveURL(/connection=local-inference/);
  await expect(page).toHaveURL(/lang=en/);
  await expect(page).toHaveURL(/source=file/);

  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    "heard mock-transcriber"
  );

  // The address loads the settings, and nothing runs without the audio.
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Language" })).toHaveValue("en");
  await expect(content(page).getByRole("radio", { name: "File" })).toBeChecked();
  await expect(run(page)).toBeDisabled();
  expect(api.sent).toHaveLength(1);

  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Language" })).toHaveValue("");
  await expect(content(page).getByRole("radio", { name: "Microphone" })).toBeChecked();
  await expect(page).not.toHaveURL(/lang=/);
  expect(api.errors).toEqual([]);
});

test("Transcribe keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { transcribers },
    operations: {
      read: (body, route) =>
        state.fail
          ? route.fulfill({ status: 400, json: { error: "unsupported audio encoding" } })
          : route.fulfill({ json: heard(body) }),
    },
  });
  await page.goto("/playground/transcribe");
  await chooseFile(page);
  await run(page).click();
  const segments = content(page).getByRole("list", { name: "Segments" });
  await expect(segments).toContainText("heard mock-transcriber");

  state.fail = true;
  await run(page).click();
  await expect(
    content(page).getByText("The server did not accept this request. Check the audio")
  ).toBeVisible();
  await expect(content(page).getByText("unsupported audio encoding")).toBeVisible();
  await expect(segments).toContainText("heard mock-transcriber");
  expect(api.errors.filter((error) => !error.includes("400"))).toEqual([]);
});

test("Transcribe retries a busy model once without a word to the person", async ({ page }) => {
  let calls = 0;
  const api = await installPlaygroundApi(page, {
    models: { transcribers },
    operations: {
      read: (body, route) => {
        calls += 1;
        return calls === 1
          ? route.fulfill({
              status: 503,
              json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
            })
          : route.fulfill({ json: heard(body) });
      },
    },
  });
  await page.goto("/playground/transcribe");
  await chooseFile(page);
  await run(page).click();
  await expect(content(page).getByRole("list", { name: "Segments" })).toContainText("heard");
  expect(calls).toBe(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Transcribe cleans up each segment beside its text as heard", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: {
      transcribers,
      generators: [{ name: "mock-generator", inputs: ["text"] }],
    },
    operations: { read: (body, route) => route.fulfill({ json: heard(body) }) },
  });
  const cleaned: Record<string, unknown>[] = [];
  await page.route("**/ai/v1/generate", async (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    cleaned.push(body);
    const messages = body.messages as Array<{ content: string }>;
    await route.fulfill({
      json: { choices: [{ message: { content: messages[1]?.content.toUpperCase() } }] },
    });
  });
  await page.goto("/playground/transcribe");
  await chooseFile(page);
  await content(page).getByRole("switch", { name: "Cleanup" }).click();
  await expect(content(page).getByRole("combobox", { name: "Cleanup model" })).toContainText(
    "mock-generator"
  );
  await run(page).click();
  const segment = content(page).getByRole("list", { name: "Segments" }).getByRole("listitem");
  await expect(segment).toContainText("As heard");
  await expect(segment).toContainText("heard mock-transcriber");
  await expect(segment).toContainText("After cleanup");
  await expect(segment).toContainText("HEARD MOCK-TRANSCRIBER");
  expect(cleaned[0]?.model).toBe("mock-generator");
  await expect(page).toHaveURL(/cleanup=mock-generator/);
  expect(api.errors).toEqual([]);
});

test("Transcribe runs on the connection and model the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { transcribers },
    lab: { transcribers: [{ name: "lab-transcriber", inputs: ["audio"] }] },
    operations: { read: (body, route) => route.fulfill({ json: heard(body) }) },
  });
  await page.goto("/playground/transcribe?model=lab-transcriber&connection=lab");
  await expect(content(page).getByRole("combobox", { name: "Transcription model" })).toContainText(
    "lab-transcriber"
  );
  await chooseFile(page);
  await run(page).click();
  await expect(content(page).getByRole("list", { name: "Segments" })).toContainText(
    "heard lab-transcriber"
  );
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-transcriber"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(content(page).getByRole("list", { name: "Segments" })).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Transcribe with no transcription model offers models to download and still runs", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: {},
    operations: { read: (body, route) => route.fulfill({ json: heard(body) }) },
  });
  await page.goto("/playground/transcribe");
  await expect(content(page).getByText(/lists no transcription model/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await content(page).getByRole("textbox", { name: "Transcription model" }).fill("typed-whisper");
  await chooseFile(page);
  await run(page).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-whisper");
  expect(api.errors).toEqual([]);
});

test("Transcribe records from the microphone with a timer and words on its buttons", async ({
  page,
}) => {
  await page.addInitScript(() => {
    navigator.mediaDevices.getUserMedia = async () => {
      const context = new AudioContext();
      const tone = context.createOscillator();
      const stream = context.createMediaStreamDestination();
      tone.connect(stream);
      tone.start();
      return stream.stream;
    };
  });
  const api = await installPlaygroundApi(page, {
    models: { transcribers },
    operations: { read: (body, route) => route.fulfill({ json: heard(body) }) },
  });
  await page.goto("/playground/transcribe");
  await content(page).getByRole("button", { name: "Record audio" }).click();
  await expect(content(page).getByText("Recording", { exact: true })).toBeVisible();
  await expect(content(page).getByText("0:01")).toBeVisible();
  await expect(run(page)).toBeDisabled();
  await content(page).getByRole("button", { name: "Stop recording" }).click();
  await expect(content(page).getByText("recording.wav")).toBeVisible();
  await expect(content(page).locator("audio")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Record again" })).toBeVisible();
  await run(page).click();
  await expect(content(page).getByRole("list", { name: "Segments" })).toContainText("heard");
  const audio = String(api.sent[0]?.body.audio ?? "");
  expect(Buffer.from(audio, "base64").subarray(0, 4).toString()).toBe("RIFF");
  expect(api.errors).toEqual([]);
});
