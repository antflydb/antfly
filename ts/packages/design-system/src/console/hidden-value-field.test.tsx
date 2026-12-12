import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { HiddenValueField } from "./index";

describe("HiddenValueField", () => {
  function Field(props: { showLabel?: string; error?: string | null; help?: string }) {
    const [value, setValue] = useState("");
    return <HiddenValueField label="Value" value={value} onChange={setValue} {...props} />;
  }

  it("hides what is typed until the labelled checkbox is checked", async () => {
    const user = userEvent.setup();
    render(<Field />);

    const field = screen.getByLabelText("Value");
    await user.type(field, "sk-123");
    expect(field).toHaveAttribute("type", "password");
    expect(field).toHaveValue("sk-123");

    await user.click(screen.getByRole("checkbox", { name: "Show value" }));
    expect(field).toHaveAttribute("type", "text");
    await user.click(screen.getByRole("checkbox", { name: "Show value" }));
    expect(field).toHaveAttribute("type", "password");
  });

  it("has no button: the only controls are the field and the checkbox", () => {
    render(<Field />);
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("takes the caller's words for the checkbox", () => {
    render(<Field showLabel="Show password" />);
    expect(screen.getByRole("checkbox", { name: "Show password" })).toBeInTheDocument();
  });

  it("describes the field by its rule, and by what is wrong in place of the rule", () => {
    const { rerender } = render(<Field help="At least eight characters." />);
    expect(screen.getByLabelText("Value")).toHaveAccessibleDescription(
      "At least eight characters."
    );
    expect(screen.getByLabelText("Value")).not.toHaveAttribute("aria-invalid");

    rerender(<Field help="At least eight characters." error="Enter the value." />);
    expect(screen.getByLabelText("Value")).toHaveAccessibleDescription("Enter the value.");
    expect(screen.getByLabelText("Value")).toHaveAttribute("aria-invalid", "true");
    expect(screen.queryByText("At least eight characters.")).toBeNull();
  });

  it("is never filled in by the browser unless the caller says what it holds", () => {
    const { rerender } = render(<HiddenValueField label="Value" value="" onChange={() => {}} />);
    expect(screen.getByLabelText("Value")).toHaveAttribute("autocomplete", "off");
    rerender(
      <HiddenValueField
        label="Password"
        value=""
        onChange={() => {}}
        autoComplete="current-password"
        name="password"
      />
    );
    expect(screen.getByLabelText("Password")).toHaveAttribute("autocomplete", "current-password");
    expect(screen.getByLabelText("Password")).toHaveAttribute("name", "password");
  });

  it("holds the field and the checkbox when disabled", () => {
    render(<HiddenValueField label="Value" value="" onChange={() => {}} disabled />);
    expect(screen.getByLabelText("Value")).toBeDisabled();
    expect(screen.getByRole("checkbox", { name: "Show value" })).toBeDisabled();
  });
});
