import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { ConfirmDialog } from "./index";

function Page({ removeOnConfirm = false }: { removeOnConfirm?: boolean }) {
  const [open, setOpen] = useState(false);
  const [gone, setGone] = useState(false);
  return (
    <>
      <button type="button">Something else</button>
      {gone ? null : (
        <button type="button" onClick={() => setOpen(true)}>
          Remove permission
        </button>
      )}
      <ConfirmDialog
        open={open}
        onOpenChange={setOpen}
        title="Remove Read on orders from alice?"
        consequence="alice loses Read on orders."
        confirmLabel="Remove permission"
        onConfirm={() => {
          if (removeOnConfirm) setGone(true);
          setOpen(false);
        }}
      />
    </>
  );
}

describe("ConfirmDialog focus", () => {
  it("hands the focus back to the control that opened it when it is cancelled", async () => {
    const user = userEvent.setup();
    render(<Page />);
    const opener = screen.getByRole("button", { name: "Remove permission" });
    await user.click(opener);
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog).toContainElement(document.activeElement as HTMLElement);

    await user.keyboard("{Escape}");
    await waitFor(() => expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument());
    expect(opener).toHaveFocus();
  });

  it("hands the focus back after the action, when the control is still on the page", async () => {
    const user = userEvent.setup();
    render(<Page />);
    const opener = screen.getByRole("button", { name: "Remove permission" });
    await user.click(opener);
    const dialog = await screen.findByRole("alertdialog");
    await user.click(
      Array.from(dialog.querySelectorAll("button")).find(
        (button) => button.textContent === "Remove permission"
      ) as HTMLElement
    );
    await waitFor(() => expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument());
    expect(opener).toHaveFocus();
  });

  it("does not look for a control the action took off the page", async () => {
    const user = userEvent.setup();
    render(<Page removeOnConfirm />);
    await user.click(screen.getByRole("button", { name: "Remove permission" }));
    const dialog = await screen.findByRole("alertdialog");
    await user.click(
      Array.from(dialog.querySelectorAll("button")).find(
        (button) => button.textContent === "Remove permission"
      ) as HTMLElement
    );
    await waitFor(() => expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument());
    expect(screen.queryByRole("button", { name: "Remove permission" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Something else" })).not.toHaveFocus();
  });
});
