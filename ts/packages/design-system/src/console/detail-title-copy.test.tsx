import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { DetailPage } from "./index";

describe("DetailPage with a name that is the identifier", () => {
  it("puts the copy control beside the title, and copies the name", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(<DetailPage title="openai.api_key" titleCopy={{ label: "key" }} />);

    const heading = screen.getByRole("heading", { level: 1, name: "openai.api_key" });
    const copy = screen.getByRole("button", { name: "Copy key" });
    expect(heading.parentElement).toContainElement(copy);
    // The name is shown once: no identity line repeats it.
    expect(screen.getAllByText("openai.api_key")).toHaveLength(1);

    await user.click(copy);
    expect(writeText).toHaveBeenCalledWith("openai.api_key");
    await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("Copied key"));
  });

  it("has no copy control beside the title unless the page asks for one", () => {
    render(
      <DetailPage title="orders" identity={[{ label: "Table ID", value: "tbl_1", copy: true }]} />
    );
    expect(screen.getAllByRole("button")).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Copy Table ID" })).toBeInTheDocument();
  });

  it("has no copy control on the notice shown to a person who may not read the object", () => {
    render(
      <DetailPage title="Secret" titleCopy={{ label: "key" }} notice="Only an administrator." />
    );
    expect(screen.queryByRole("button")).toBeNull();
  });
});
