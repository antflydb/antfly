import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { SettingsPageAbsent } from "./index";
import { TestConsole } from "./test-support/console";

describe("SettingsPageAbsent", () => {
  it("names the noun, says why in one sentence, and offers the way back to the object", () => {
    render(
      <TestConsole initial="/secrets/openai.api_key/settings">
        <SettingsPageAbsent
          noun="secret"
          message="Only a secret this server stores has settings."
          back={{ label: "Back to the secret", href: "/secrets/openai.api_key" }}
        />
      </TestConsole>
    );
    expect(
      screen.getByRole("heading", { level: 1, name: "No settings for this secret" })
    ).toBeInTheDocument();
    expect(screen.getByText("Only a secret this server stores has settings.")).toBeVisible();
    expect(screen.getByRole("link", { name: "Back to the secret" })).toHaveAttribute(
      "href",
      "/secrets/openai.api_key"
    );
    // The page has no form and no other control.
    expect(screen.queryByRole("button")).toBeNull();
  });
});
