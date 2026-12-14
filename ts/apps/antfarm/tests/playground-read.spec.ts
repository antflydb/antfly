import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Read image, end to end. The API is mocked: the reader finds one line of
 * text in each image, with a region and a field, and answers in reverse of
 * the order the images were sent in.
 */

const readers = [
  { name: "mock-reader", inputs: ["image"] },
  { name: "mock-reader-second", inputs: ["image"] },
];

const PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64"
);

function readInReverse(body: Record<string, unknown>) {
  const images = body.images as unknown[];
  return {
    object: "list",
    model: body.model,
    usage: { completion_tokens: images.length * 4 },
    data: images
      .map((_, index) => ({
        object: "read",
        index,
        text: `text of image ${index + 1}`,
        fields: { image: `${index + 1}` },
        regions: [
          { text: `text of image ${index + 1}`, bbox: [100, 50, 400, 100], confidence: 0.98 },
        ],
      }))
      .reverse(),
  };
}

async function noAppleOcr(page: Page) {
  await page.route("**/ai/v1/_antfarm/readers", (route) =>
    route.fulfill({ json: { apple_ocr: { available: false } } })
  );
}

test("Read image reads the sample invoice and keeps its settings in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { readers },
    operations: { read: (body, route) => route.fulfill({ json: readInReverse(body) }) },
  });
  await noAppleOcr(page);
  await page.goto("/playground/read");
  await expect(content(page).getByRole("heading", { level: 1, name: "Read image" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Read images" })).toBeDisabled();

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await expect(content(page).getByText("Image 1: sample-invoice.png")).toBeVisible();
  await content(page).getByRole("textbox", { name: "Max tokens" }).fill("64");
  await content(page).getByRole("button", { name: "Read images" }).click();

  await expect(content(page).getByText("text of image 1")).toBeVisible();
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body.model).toBe("mock-reader");
  expect(api.sent[0]?.body.max_tokens).toBe(64);
  expect((api.sent[0]?.body.images as Array<{ url: string }>)[0]?.url).toMatch(
    /^data:image\/png;base64,/
  );
  await expect(page).toHaveURL(/model=mock-reader/);
  await expect(page).toHaveURL(/max=64/);
  await expect(page).toHaveURL(/images=1/);

  // Fields and regions, the regions drawn over the image and listed.
  await content(page).getByRole("radio", { name: "Fields" }).click();
  await expect(content(page).getByRole("table", { name: "Fields" })).toContainText("image");
  await content(page).getByRole("radio", { name: "Regions" }).click();
  await expect(page).toHaveURL(/view=regions/);
  await expect(content(page).getByRole("table", { name: "Regions" })).toContainText(
    "100, 50 to 400, 100"
  );
  await expect(
    content(page).getByText(/in pixels of the image, which is 600 by 300/)
  ).toBeVisible();
  await content(page).getByRole("switch", { name: "Show boxes" }).click();
  await expect(content(page).getByRole("switch", { name: "Show boxes" })).not.toBeChecked();

  // Raw shows the request with each image by its name, and the response.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText(
    "data URI of sample-invoice.png"
  );
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    "text of image 1"
  );

  // Opening the address again loads the settings, and runs nothing until images are added.
  await content(page).getByRole("radio", { name: "Text" }).click();
  const sent = api.sent.length;
  await page.reload();
  await expect(content(page).getByText(/holds the settings of a read of 1 image/)).toBeVisible();
  await expect(content(page).getByRole("textbox", { name: "Max tokens" })).toHaveValue("64");
  expect(api.sent).toHaveLength(sent);

  // Reset empties the request and the address.
  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Max tokens" })).toHaveValue("");
  await expect(page).not.toHaveURL(/images=/);
  expect(api.errors).toEqual([]);
});

test("Read image shows each image's own result when the server reorders them", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { readers },
    operations: { read: (body, route) => route.fulfill({ json: readInReverse(body) }) },
  });
  await noAppleOcr(page);
  await page.goto("/playground/read");
  await content(page)
    .locator('input[type="file"]')
    .setInputFiles([
      { name: "first.png", mimeType: "image/png", buffer: PNG },
      { name: "second.png", mimeType: "image/png", buffer: PNG },
    ]);
  await expect(content(page).getByText("Image 2: second.png")).toBeVisible();
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("text of image 1")).toBeVisible();
  await content(page).getByRole("radio", { name: "Image 2" }).click();
  await expect(content(page).getByText("text of image 2")).toBeVisible();
  await expect(page).toHaveURL(/image=2/);

  // Removing an image changes the request and leaves the result of the run.
  await content(page).getByRole("button", { name: "Remove first.png" }).click();
  await expect(content(page).getByText("text of image 2")).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("Read image keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { readers },
    operations: {
      read: (body, route) =>
        state.fail
          ? route.fulfill({ status: 404, json: { error: "MODEL_NOT_FOUND", message: "nope" } })
          : route.fulfill({ json: readInReverse(body) }),
    },
  });
  await noAppleOcr(page);
  await page.goto("/playground/read");
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("text of image 1")).toBeVisible();

  state.fail = true;
  await content(page).getByRole("textbox", { name: "Prompt" }).fill("<OCR>");
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("The model the request names was not found")).toBeVisible();
  await expect(content(page).getByText("MODEL_NOT_FOUND")).toBeVisible();
  await expect(content(page).getByText("text of image 1")).toBeVisible();
  expect(api.errors.filter((error) => !error.includes("404"))).toEqual([]);
});

test("Read image retries a busy reader once without a word to the person", async ({ page }) => {
  let calls = 0;
  const api = await installPlaygroundApi(page, {
    models: { readers },
    operations: {
      read: (body, route) => {
        calls += 1;
        return calls === 1
          ? route.fulfill({
              status: 503,
              json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
            })
          : route.fulfill({ json: readInReverse(body) });
      },
    },
  });
  await noAppleOcr(page);
  await page.goto("/playground/read");
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("text of image 1")).toBeVisible();
  expect(calls).toBe(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Read image runs on the connection and reader the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { readers },
    lab: { readers: [{ name: "lab-reader", inputs: ["image"] }] },
    operations: { read: (body, route) => route.fulfill({ json: readInReverse(body) }) },
  });
  await noAppleOcr(page);
  await page.goto("/playground/read?model=lab-reader&connection=lab");
  await expect(content(page).getByRole("combobox", { name: "Reader" })).toContainText("lab-reader");
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("text of image 1")).toBeVisible();
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-reader"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(content(page).getByText("text of image 1")).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Read image with no reader offers models to download, and Apple Vision OCR still reads", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, { models: {} });
  await page.route("**/ai/v1/_antfarm/readers", (route) =>
    route.fulfill({ json: { apple_ocr: { available: true } } })
  );
  const sent: Record<string, unknown>[] = [];
  await page.route("**/ai/v1/_antfarm/readers/apple", (route) => {
    sent.push(route.request().postDataJSON());
    return route.fulfill({
      json: {
        object: "list",
        model: "Apple Vision OCR",
        data: [{ object: "read", index: 0, text: "INVOICE", regions: [] }],
      },
    });
  });
  await page.goto("/playground/read");
  await expect(content(page).getByText(/lists no reader model/)).toBeVisible();
  await expect(content(page).getByText(/Apple Vision OCR still reads/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await expect(content(page).getByRole("combobox", { name: "Reader" })).toContainText(
    "Apple Vision OCR"
  );
  await content(page).getByRole("combobox", { name: "Recognition" }).click();
  await page.getByRole("option", { name: "Fast" }).click();
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await content(page).getByRole("button", { name: "Read images" }).click();
  await expect(content(page).getByText("INVOICE", { exact: true })).toBeVisible();
  expect(sent).toHaveLength(1);
  expect(sent[0]?.recognition_level).toBe("fast");
  expect(sent[0]?.model).toBeUndefined();
  await expect(page).toHaveURL(/level=fast/);
  expect(api.errors).toEqual([]);
});
