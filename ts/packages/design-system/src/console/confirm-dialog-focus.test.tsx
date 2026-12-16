import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { CONSOLE_CONTENT_ID, ConfirmDialog, ConsoleContent } from "./index";

function Page({
  removeOnConfirm = false,
  removeAfterClose = false,
}: {
  removeOnConfirm?: boolean;
  /** The row goes once the list is read again, after the dialog has closed. */
  removeAfterClose?: boolean;
}) {
  const [open, setOpen] = useState(false);
  const [gone, setGone] = useState(false);
  return (
    <ConsoleContent>
      <h1>Permissions</h1>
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
          if (removeAfterClose) setTimeout(() => setGone(true), 50);
        }}
      />
    </ConsoleContent>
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
    // The focus goes to the page's heading, and is not left on nothing.
    expect(screen.getByRole("heading", { level: 1, name: "Permissions" })).toHaveFocus();
  });

  it("moves the focus to the page's heading when the control is taken away after the dialog closed", async () => {
    const user = userEvent.setup();
    render(<Page removeAfterClose />);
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
    await waitFor(() => expect(opener).not.toBeInTheDocument());
    await waitFor(() =>
      expect(screen.getByRole("heading", { level: 1, name: "Permissions" })).toHaveFocus()
    );
    expect(document.activeElement).not.toBe(document.body);
  });

  it("moves the focus to the content region when the page has no heading", async () => {
    const user = userEvent.setup();
    function Headless() {
      const [open, setOpen] = useState(false);
      const [gone, setGone] = useState(false);
      return (
        <ConsoleContent>
          {gone ? null : (
            <button type="button" onClick={() => setOpen(true)}>
              Delete row
            </button>
          )}
          <ConfirmDialog
            open={open}
            onOpenChange={setOpen}
            title="Delete row?"
            consequence="The row is removed."
            confirmLabel="Delete row"
            onConfirm={() => {
              setGone(true);
              setOpen(false);
            }}
          />
        </ConsoleContent>
      );
    }
    render(<Headless />);
    await user.click(screen.getByRole("button", { name: "Delete row" }));
    const dialog = await screen.findByRole("alertdialog");
    await user.click(within(dialog).getByRole("button", { name: "Delete row" }));
    await waitFor(() => expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument());
    expect(document.getElementById(CONSOLE_CONTENT_ID)).toHaveFocus();
  });
});
