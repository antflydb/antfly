import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { ConfirmDialog, SecretRevealDialog } from "./index";

describe("ConfirmDialog", () => {
  it("states the consequence and confirms with a button that names the action", () => {
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Revoke key Production?"
        consequence="Applications using this key lose access to this table immediately."
        confirmLabel="Revoke key"
        onConfirm={onConfirm}
      />
    );

    const dialog = screen.getByRole("alertdialog", { name: "Revoke key Production?" });
    expect(dialog).toHaveAccessibleDescription(
      "Applications using this key lose access to this table immediately."
    );
    expect(screen.queryByRole("textbox")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Revoke key" }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });

  it("requires typing the object's name when one is given", () => {
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Delete table Production?"
        consequence="All data, backups and keys of this table are deleted."
        confirmLabel="Delete table"
        confirmName="production"
        onConfirm={onConfirm}
      />
    );

    const confirm = screen.getByRole("button", { name: "Delete table" });
    expect(confirm).toBeDisabled();
    const input = screen.getByLabelText("Type production to confirm.");
    fireEvent.change(input, { target: { value: "prod" } });
    expect(confirm).toBeDisabled();
    fireEvent.change(input, { target: { value: "production" } });
    expect(confirm).toBeEnabled();
    fireEvent.click(confirm);
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });

  function typedName(confirmName: string) {
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Delete table?"
        consequence="All data is deleted."
        confirmLabel="Delete table"
        confirmName={confirmName}
        onConfirm={vi.fn()}
      />
    );
    return {
      confirm: screen.getByRole("button", { name: "Delete table" }),
      type: (value: string) => fireEvent.change(screen.getByRole("textbox"), { target: { value } }),
    };
  }

  it("compares the typed name exactly: a different case does not confirm", () => {
    const { confirm, type } = typedName("Production");
    type("production");
    expect(confirm).toBeDisabled();
    type("PRODUCTION");
    expect(confirm).toBeDisabled();
    type("Production");
    expect(confirm).toBeEnabled();
  });

  it("ignores spaces around the typed name and around the name itself, and none inside", () => {
    const { confirm, type } = typedName("  Field notes ");
    type("Field notes");
    expect(confirm).toBeEnabled();
    type("   Field notes  ");
    expect(confirm).toBeEnabled();
    type("Fieldnotes");
    expect(confirm).toBeDisabled();
    type("Field  notes");
    expect(confirm).toBeDisabled();
  });

  it.each(["", "   "])("is never confirmed by typing nothing when the name is %j", (name) => {
    const { confirm, type } = typedName(name);
    expect(confirm).toBeDisabled();
    type("");
    expect(confirm).toBeDisabled();
    type("   ");
    expect(confirm).toBeDisabled();
  });

  it("blocks both buttons while the action is pending", () => {
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Revoke key Production?"
        consequence="Applications using this key lose access immediately."
        confirmLabel="Revoke key"
        onConfirm={vi.fn()}
        pending
      />
    );

    expect(screen.getByRole("button", { name: "Revoke key" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Cancel" })).toBeDisabled();
  });
});

/** The dialog as a page uses it: open until Done says otherwise. */
function RevealUntilDone({ onDone }: { onDone: () => void }) {
  const [open, setOpen] = useState(true);
  return (
    <div>
      <button type="button">Outside the dialog</button>
      <SecretRevealDialog
        open={open}
        onDone={() => {
          onDone();
          setOpen(false);
        }}
        title="Key created"
        description="Copy this key now. It is not shown again."
        secret={{ label: "Key", value: "af_live_secret" }}
      />
    </div>
  );
}

describe("SecretRevealDialog", () => {
  function reveal(onDone: () => void) {
    return (
      <SecretRevealDialog
        open
        onDone={onDone}
        title="Key created"
        description="Copy this key now. It is not shown again."
        secret={{ label: "Key", value: "af_live_secret" }}
        snippet={{ label: "Environment", value: "ANTFLY_API_KEY=af_live_secret" }}
      />
    );
  }

  it("names the secret, shows it whole, and copies it with a button that has a visible label", () => {
    render(reveal(vi.fn()));

    expect(screen.getByRole("alertdialog", { name: "Key created" })).toBeInTheDocument();
    // The label on the page is the accessible name of the value.
    const secret = screen.getByRole("group", { name: "Key" });
    expect(secret.textContent).toBe("af_live_secret");
    expect(secret).toHaveAttribute("aria-labelledby", screen.getByText("Key").id);
    expect(secret.className).not.toContain("truncate");
    const copy = screen.getByRole("button", { name: "Copy key" });
    expect(copy).toHaveTextContent("Copy key");
    expect(copy).not.toHaveAttribute("aria-label");
    expect(screen.getByRole("button", { name: "Copy environment" })).toBeInTheDocument();
    expect(screen.getByText("ANTFLY_API_KEY=af_live_secret")).toBeInTheDocument();
  });

  it("stays open after Escape and after a click outside, and closes only with Done", async () => {
    const user = userEvent.setup();
    const onDone = vi.fn();
    render(<RevealUntilDone onDone={onDone} />);
    const dialog = () => screen.queryByRole("alertdialog", { name: "Key created" });
    const overlay = document.querySelector('[data-slot="alert-dialog-overlay"]');

    // Escape reaches the dialog and is refused there, so it does not close.
    const escapeKey = new KeyboardEvent("keydown", {
      key: "Escape",
      bubbles: true,
      cancelable: true,
    });
    act(() => {
      (dialog() as HTMLElement).dispatchEvent(escapeKey);
    });
    expect(escapeKey.defaultPrevented).toBe(true);
    await user.keyboard("{Escape}");
    expect(onDone).not.toHaveBeenCalled();
    expect(dialog()).toBeInTheDocument();

    // Neither does pressing on the overlay or anywhere else outside it.
    if (overlay) {
      fireEvent.pointerDown(overlay);
      fireEvent.click(overlay);
    }
    fireEvent.pointerDown(document.body);
    fireEvent.click(document.body);
    expect(onDone).not.toHaveBeenCalled();
    expect(dialog()).toBeInTheDocument();

    // There is no other way out: no Cancel and no close button.
    const buttons = within(dialog() as HTMLElement)
      .getAllByRole("button")
      .map((button) => button.textContent);
    expect(buttons).toEqual(["Copy key", "Done"]);

    await user.click(screen.getByRole("button", { name: "Done" }));
    expect(onDone).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(dialog()).not.toBeInTheDocument());
  });
});
