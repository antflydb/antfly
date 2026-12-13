import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import {
  CreatePage,
  FormField,
  Operation,
  type OperationProps,
  Step,
  StepOperation,
  type StepOperationProps,
} from "./index";

function page(options: { accessInactive: boolean; onSubmit?: () => void; note?: string }) {
  return (
    <CreatePage
      title="Create key"
      description="A key connects an application to this table."
      cancelHref="/keys"
      submit={{ label: "Create key", note: options.note }}
      onSubmit={options.onSubmit ?? vi.fn()}
    >
      <Step title="Name">
        <input aria-label="Key name" />
      </Step>
      <Step title="Access" inactive={options.accessInactive}>
        <input aria-label="Table" />
      </Step>
    </CreatePage>
  );
}

describe("CreatePage", () => {
  it("numbers the steps in order and has one submit button and a cancel link", () => {
    render(page({ accessInactive: false }));

    const steps = screen.getAllByRole("heading", { level: 2 });
    expect(steps.map((step) => step.textContent)).toEqual(["Step 1: Name", "Step 2: Access"]);
    expect(screen.getByRole("link", { name: "Cancel" })).toHaveAttribute("href", "/keys");

    const solid = document.querySelectorAll('[data-variant="default"]');
    expect(solid).toHaveLength(1);
    expect(solid[0]).toHaveTextContent("Create key");
    expect(solid[0]).toHaveAttribute("type", "submit");
  });

  it("keeps a later step visible but inactive, and holds submit until it is active", () => {
    const onSubmit = vi.fn();
    const { rerender } = render(page({ accessInactive: true, onSubmit }));

    expect(screen.getByLabelText("Table")).toBeVisible();
    expect(screen.getByLabelText("Table")).toBeDisabled();
    expect(screen.getByLabelText("Key name")).toBeEnabled();
    // The button stays pressable, and pressing it says what is still needed.
    fireEvent.click(screen.getByRole("button", { name: "Create key" }));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(screen.getByRole("status")).toHaveTextContent("Complete the steps above first.");

    rerender(page({ accessInactive: false, onSubmit }));
    expect(screen.getByLabelText("Table")).toBeEnabled();
    fireEvent.click(screen.getByRole("button", { name: "Create key" }));
    expect(onSubmit).toHaveBeenCalledTimes(1);
  });

  it("states the cost before the button that incurs it", () => {
    render(
      page({
        accessInactive: false,
        note: "Creating this key revokes the one before it.",
      })
    );

    const note = screen.getByText("Creating this key revokes the one before it.");
    const button = screen.getByRole("button", { name: "Create key" });
    expect(note.compareDocumentPosition(button) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("rejects children that are not steps", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <CreatePage
          title="Create key"
          cancelHref="/keys"
          submit={{ label: "Create key" }}
          onSubmit={vi.fn()}
        >
          <input aria-label="Loose field" />
        </CreatePage>
      )
    ).toThrow(/CreatePage accepts only/);
    quiet.mockRestore();
  });

  it("says in sight what is still needed while the button is held", () => {
    const { rerender } = render(page({ accessInactive: true }));

    // With no sentence from the page, an inactive step gets the general one.
    const button = screen.getByRole("button", { name: "Create key" });
    expect(screen.getByText("Complete the steps above first.")).toBeVisible();
    expect(button).toHaveAccessibleDescription("Complete the steps above first.");

    rerender(page({ accessInactive: false }));
    expect(screen.queryByText("Complete the steps above first.")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Create key" })).not.toHaveAccessibleDescription();
  });

  it("keeps the button pressable on the page's own sentence, and tells the page when a submit is refused", () => {
    const onSubmit = vi.fn();
    const onIncomplete = vi.fn();
    render(
      <CreatePage
        title="Create key"
        cancelHref="/keys"
        submit={{ label: "Create key", needs: "Enter a key name." }}
        onSubmit={onSubmit}
        onIncomplete={onIncomplete}
      >
        <Step title="Name">
          <input aria-label="Key name" />
        </Step>
      </CreatePage>
    );

    const button = screen.getByRole("button", { name: "Create key" });
    expect(button).toBeEnabled();
    expect(button).toHaveAccessibleDescription("Enter a key name.");
    expect(screen.getByText("Enter a key name.")).toBeVisible();

    fireEvent.click(button);
    expect(onSubmit).not.toHaveBeenCalled();
    expect(onIncomplete).toHaveBeenCalledTimes(1);

    // On a page with one step, the Enter key submits the form the same way.
    fireEvent.submit(button.closest("form") as HTMLFormElement);
    expect(onIncomplete).toHaveBeenCalledTimes(2);
  });

  it("shows the errors, moves focus to the first invalid field and announces the count", async () => {
    function Form() {
      const [name, setName] = useState("");
      const [shown, setShown] = useState(false);
      const nameError = shown && !name ? "Enter a key name." : null;
      const tableError = shown ? "Choose a table." : null;
      return (
        <CreatePage
          title="Create key"
          cancelHref="/keys"
          submit={{ label: "Create key", needs: name ? "Choose a table." : "Enter a key name." }}
          onSubmit={vi.fn()}
          onIncomplete={() => setShown(true)}
        >
          <Step title="Name">
            <input aria-label="Description" />
            <FormField label="Key name" error={nameError}>
              {(control) => (
                <input {...control} value={name} onChange={(e) => setName(e.target.value)} />
              )}
            </FormField>
            <FormField label="Table" error={tableError}>
              {(control) => <input {...control} />}
            </FormField>
          </Step>
        </CreatePage>
      );
    }
    render(<Form />);
    await userEvent.click(screen.getByRole("button", { name: "Create key" }));
    expect(
      screen.getByText("Choose a table.", { selector: "[data-slot=field-error]" })
    ).toBeVisible();
    expect(screen.getByLabelText("Key name")).toHaveFocus();
    expect(screen.getByRole("status")).toHaveTextContent(
      "Enter a key name. 2 fields need a change."
    );

    await userEvent.type(screen.getByLabelText("Key name"), "reporting");
    await userEvent.click(screen.getByRole("button", { name: "Create key" }));
    expect(screen.getByLabelText("Table")).toHaveFocus();
    expect(screen.getByRole("status")).toHaveTextContent("Choose a table. 1 field needs a change.");
  });

  it("submits on Enter in a text field when the page has a single step", async () => {
    const onSubmit = vi.fn();
    render(
      <CreatePage
        title="Create connection"
        cancelHref="/connections"
        submit={{ label: "Create connection" }}
        onSubmit={onSubmit}
      >
        <Step title="Connection">
          <input aria-label="Connection name" />
        </Step>
      </CreatePage>
    );

    const name = screen.getByLabelText("Connection name");
    // The key is left to the browser, which submits the form.
    expect(fireEvent.keyDown(name, { key: "Enter" })).toBe(true);
    await userEvent.type(name, "Warehouse{Enter}");
    expect(onSubmit).toHaveBeenCalledTimes(1);
  });

  it("does nothing on Enter in a text field when the page has several steps", async () => {
    const onSubmit = vi.fn();
    const onIncomplete = vi.fn();
    render(
      <CreatePage
        title="Create key"
        cancelHref="/keys"
        submit={{ label: "Create key" }}
        onSubmit={onSubmit}
        onIncomplete={onIncomplete}
      >
        <Step title="Name">
          <input aria-label="Key name" />
          <input aria-label="Expires" type="number" />
          <textarea aria-label="Notes" />
          <input aria-label="Read only" type="checkbox" />
        </Step>
        <Step title="Access">
          <input aria-label="Table" />
        </Step>
      </CreatePage>
    );

    const name = screen.getByLabelText("Key name");
    // The key is taken, so the browser does not submit the form.
    expect(fireEvent.keyDown(name, { key: "Enter" })).toBe(false);
    expect(fireEvent.keyDown(screen.getByLabelText("Expires"), { key: "Enter" })).toBe(false);
    await userEvent.type(name, "Reporting{Enter}");
    await userEvent.type(screen.getByLabelText("Table"), "orders{Enter}");
    expect(onSubmit).not.toHaveBeenCalled();
    expect(onIncomplete).not.toHaveBeenCalled();
    // What was typed stays, and other keys are not taken.
    expect(name).toHaveValue("Reporting");
    expect(fireEvent.keyDown(name, { key: "a" })).toBe(true);

    // Enter keeps its own meaning where it has one: a new line, a choice, a button.
    expect(fireEvent.keyDown(screen.getByLabelText("Notes"), { key: "Enter" })).toBe(true);
    expect(fireEvent.keyDown(screen.getByLabelText("Read only"), { key: "Enter" })).toBe(true);
    const button = screen.getByRole("button", { name: "Create key" });
    expect(fireEvent.keyDown(button, { key: "Enter" })).toBe(true);
    // The button at the end still creates the object.
    await userEvent.click(button);
    expect(onSubmit).toHaveBeenCalledTimes(1);
  });

  it("moves focus to a failure when it appears and brings it into view", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const view = (error: string | null) => (
      <CreatePage
        title="Create key"
        cancelHref="/keys"
        submit={{ label: "Create key" }}
        onSubmit={vi.fn()}
        error={error}
      >
        <Step title="Name">
          <input aria-label="Key name" />
        </Step>
      </CreatePage>
    );
    const { rerender } = render(view(null));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();

    rerender(view("The key could not be created. Try again."));
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("The key could not be created. Try again.");
    expect(alert).toHaveFocus();
    expect(scrollIntoView).toHaveBeenCalledTimes(1);
  });

  it("shows one notice in place of the steps and the button when the page may not be opened", () => {
    render(
      <CreatePage
        title="Create key"
        cancelHref="/keys"
        submit={{ label: "Create key" }}
        onSubmit={vi.fn()}
        notice="You do not have permission to see the keys of this table."
      >
        <Step title="Name">
          <input aria-label="Key name" />
        </Step>
      </CreatePage>
    );

    expect(screen.getByRole("heading", { level: 1, name: "Create key" })).toBeVisible();
    expect(
      screen.getByText("You do not have permission to see the keys of this table.")
    ).toBeVisible();
    expect(screen.queryByLabelText("Key name")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Create key" })).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Cancel" })).toHaveAttribute("href", "/keys");
  });

  describe("with an operation", () => {
    function exportPage(operation: Partial<OperationProps> & { started: boolean }) {
      return (
        <CreatePage
          title="Export for Antfly Lite"
          cancelHref="/backups"
          cancelLabel="Back to backups"
          submit={{ label: "Start export" }}
          onSubmit={vi.fn()}
        >
          <Operation
            title="Download"
            waiting="The snapshot can be downloaded here when the export finishes."
            {...operation}
          />
          <Step title="Start">
            <p>What the snapshot contains.</p>
          </Step>
        </CreatePage>
      );
    }
    const section = () => document.querySelector('[data-slot="create-operation"]') as HTMLElement;

    it("places it after the button as the last, numbered section, and does not hold the button for it", () => {
      const onSubmit = vi.fn();
      render(
        <CreatePage
          title="Export for Antfly Lite"
          cancelHref="/backups"
          submit={{ label: "Start export" }}
          onSubmit={onSubmit}
        >
          <Operation title="Download" started={false} waiting="Nothing yet." />
          <Step title="Start">
            <p>What the snapshot contains.</p>
          </Step>
        </CreatePage>
      );

      expect(
        screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
      ).toEqual(["Step 1: Start", "Step 2: Download"]);
      const submit = screen.getByRole("button", { name: "Start export" });
      expect(
        submit.compareDocumentPosition(section()) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
      expect(section().parentElement?.lastElementChild).toBe(section());
      expect(section()).toHaveAttribute("data-inactive", "true");
      expect(section()).toHaveTextContent("Nothing yet.");
      expect(submit).toBeEnabled();
      expect(screen.queryByText("Complete the steps above first.")).not.toBeInTheDocument();
      fireEvent.click(submit);
      expect(onSubmit).toHaveBeenCalledOnce();
    });

    it("names the link back to the list when Cancel would read as an action", () => {
      render(exportPage({ started: false }));
      expect(screen.getByRole("link", { name: "Back to backups" })).toHaveAttribute(
        "href",
        "/backups"
      );
      expect(screen.queryByRole("link", { name: "Cancel" })).not.toBeInTheDocument();
    });

    it("accepts one operation only", () => {
      const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
      expect(() =>
        render(
          <CreatePage title="Export" cancelHref="/x" submit={{ label: "Start" }} onSubmit={vi.fn()}>
            <Operation title="One" started={false} waiting="Nothing yet." />
            <Operation title="Two" started={false} waiting="Nothing yet." />
          </CreatePage>
        )
      ).toThrow(/at most one operation/);
      error.mockRestore();
    });

    it("moves focus to it when the operation starts, and announces its status", () => {
      const view = render(exportPage({ started: false }));
      expect(section()).not.toHaveFocus();

      view.rerender(
        exportPage({
          started: true,
          status: { kind: "info", label: "Exporting" },
          sentence: "The snapshot is being made.",
        })
      );
      expect(section()).toHaveFocus();
      const live = within(section()).getByRole("status");
      expect(live).toHaveAttribute("aria-live", "polite");
      expect(live).toHaveTextContent("Exporting");
      expect(live).toHaveTextContent("The snapshot is being made.");

      // A change of status is a change inside the same live region.
      view.rerender(
        exportPage({
          started: true,
          status: { kind: "ok", label: "Ready" },
          sentence: "The snapshot is ready.",
        })
      );
      expect(within(section()).getByRole("status")).toBe(live);
      expect(live).toHaveTextContent("Ready");
    });

    it("does not take focus when the page opens on an operation that already started", () => {
      render(exportPage({ started: true, status: { kind: "info", label: "Exporting" } }));
      expect(section()).not.toHaveFocus();
    });

    it("shows loading, not found, and a load failure with a retry", () => {
      const onRetry = vi.fn();
      const view = render(exportPage({ started: true, loading: true }));
      expect(within(section()).getByRole("status")).toHaveTextContent("Loading");

      view.rerender(exportPage({ started: true, notFound: "This export does not exist." }));
      expect(section()).toHaveTextContent("This export does not exist.");

      view.rerender(
        exportPage({ started: true, error: { message: "It could not be loaded.", onRetry } })
      );
      expect(section()).toHaveTextContent("It could not be loaded.");
      fireEvent.click(within(section()).getByRole("button", { name: "Retry" }));
      expect(onRetry).toHaveBeenCalledOnce();

      // A failure of the operation itself has a reason and nothing to retry.
      view.rerender(exportPage({ started: true, error: { message: "Model incompatible." } }));
      expect(section()).toHaveTextContent("Model incompatible.");
      expect(within(section()).queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();
    });

    it("shows result values whole with a copy button, and a short list of actions", () => {
      vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText: vi.fn() } });
      const onDownload = vi.fn();
      render(
        exportPage({
          started: true,
          status: { kind: "ok", label: "Ready" },
          values: [{ label: "Checksum", description: "The SHA-256 of the file.", value: "abc123" }],
          actions: [
            { label: "Download snapshot", onSelect: onDownload },
            { label: "Cancel export", onSelect: vi.fn(), unavailableReason: "Admins can cancel." },
          ],
        })
      );

      expect(within(section()).getByText("abc123")).toBeVisible();
      expect(section()).toHaveTextContent("The SHA-256 of the file.");
      expect(within(section()).getByRole("button", { name: "Copy checksum" })).toBeVisible();
      const download = within(section()).getByRole("button", { name: "Download snapshot" });
      expect(download).toHaveAttribute("data-variant", "outline");
      fireEvent.click(download);
      expect(onDownload).toHaveBeenCalledOnce();
      const cancel = within(section()).getByRole("button", { name: "Cancel export" });
      expect(cancel).toBeDisabled();
      expect(cancel).toHaveAccessibleDescription("Admins can cancel.");
      vi.unstubAllGlobals();
    });

    it("rejects more than three actions", () => {
      const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
      const action = (label: string) => ({ label, onSelect: vi.fn() });
      expect(() =>
        render(
          exportPage({
            started: true,
            actions: [action("One"), action("Two"), action("Three"), action("Four")],
          })
        )
      ).toThrow(/at most 3 actions/);
      error.mockRestore();
    });
  });

  it("holds the button, with a retry, while something it depends on could not be loaded", () => {
    const onRetry = vi.fn();
    const onSubmit = vi.fn();
    render(
      <CreatePage
        title="Export"
        cancelHref="/x"
        submit={{ label: "Start export" }}
        onSubmit={onSubmit}
        loadError={{ message: "It could not be checked.", onRetry }}
      >
        <Step title="Start">
          <p>Text.</p>
        </Step>
      </CreatePage>
    );
    expect(screen.getByText("It could not be checked.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Start export" })).toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledOnce();
    expect(onSubmit).not.toHaveBeenCalled();
  });
});

describe("StepOperation", () => {
  function uploadPage(operation: Omit<StepOperationProps, "label">, snapshotInactive = false) {
    return (
      <CreatePage
        title="Create table"
        cancelHref="/tables"
        submit={{ label: "Create table" }}
        onSubmit={vi.fn()}
      >
        <Step title="Snapshot" inactive={snapshotInactive}>
          <input aria-label="Snapshot file" type="file" />
          <StepOperation label="Transfer" {...operation} />
        </Step>
        <Step title="Name">
          <input aria-label="Table name" />
        </Step>
      </CreatePage>
    );
  }
  const part = () => screen.getByRole("group", { name: "Transfer" });

  it("is part of the step whose field starts it, before the page's button", () => {
    render(uploadPage({ actions: [{ label: "Upload snapshot", onSelect: vi.fn() }] }));

    const step = screen.getByRole("heading", { level: 2, name: /Snapshot/ }).closest("section");
    expect(step).toContainElement(part());
    expect(part()).toHaveAttribute("data-slot", "step-operation");
    const field = screen.getByLabelText("Snapshot file");
    expect(field.compareDocumentPosition(part()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    const submit = screen.getByRole("button", { name: "Create table" });
    expect(part().compareDocumentPosition(submit) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // It is not a numbered section of its own, and it is not the operation after the button.
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Step 1: Snapshot", "Step 2: Name"]);
    expect(document.querySelector('[data-slot="create-operation"]')).toBeNull();
  });

  it("shows where the operation is and what that means, in one live region", () => {
    const view = render(
      uploadPage({
        status: { kind: "info", label: "Verifying" },
        sentence: "The snapshot is being checked.",
      })
    );

    const live = within(part()).getByRole("status");
    expect(live).toHaveAttribute("aria-live", "polite");
    expect(live).toHaveTextContent("Verifying");
    expect(live).toHaveTextContent("The snapshot is being checked.");

    view.rerender(
      uploadPage({
        status: { kind: "ok", label: "Verified" },
        sentence: "The snapshot is verified.",
      })
    );
    expect(within(part()).getByRole("status")).toBe(live);
    expect(live).toHaveTextContent("Verified");
  });

  it("shows measured progress as a labelled bar and a whole percentage", () => {
    const view = render(
      uploadPage({
        status: { kind: "info", label: "Uploading" },
        progress: { label: "Uploading", percent: 42.9 },
      })
    );

    const bar = within(part()).getByRole("progressbar", { name: "Uploading" });
    expect(bar).toHaveAttribute("aria-valuenow", "42");
    expect(part()).toHaveTextContent("Uploading: 42%");
    // Progress changes too often to be read out as it does.
    expect(within(part()).getByRole("status")).not.toContainElement(bar);

    view.rerender(uploadPage({ progress: { label: "Checking the file", percent: 250 } }));
    expect(within(part()).getByRole("progressbar", { name: "Checking the file" })).toHaveAttribute(
      "aria-valuenow",
      "100"
    );
    expect(part()).toHaveTextContent("Checking the file: 100%");

    view.rerender(uploadPage({ progress: { label: "Uploading", percent: -5 } }));
    expect(part()).toHaveTextContent("Uploading: 0%");

    view.rerender(uploadPage({ progress: null }));
    expect(within(part()).queryByRole("progressbar")).not.toBeInTheDocument();
  });

  it("shows result values whole with a copy button, and its actions as plain buttons", () => {
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText: vi.fn() } });
    const onCancel = vi.fn();
    render(
      uploadPage({
        status: { kind: "ok", label: "Verified" },
        values: [
          {
            label: "Compatibility report",
            description: "What the check found.",
            value: '{"verdict":"compatible"}',
          },
        ],
        actions: [
          { label: "Cancel transfer", onSelect: onCancel },
          { label: "Open table", href: "/tables/i-1" },
          { label: "Resume upload", onSelect: vi.fn(), unavailableReason: "Not in this browser." },
        ],
      })
    );

    expect(within(part()).getByText('{"verdict":"compatible"}')).toBeVisible();
    expect(part()).toHaveTextContent("What the check found.");
    expect(within(part()).getByRole("button", { name: "Copy compatibility report" })).toBeVisible();
    const cancel = within(part()).getByRole("button", { name: "Cancel transfer" });
    expect(cancel).toHaveAttribute("data-variant", "outline");
    // A button inside the form does not submit it.
    expect(cancel).toHaveAttribute("type", "button");
    fireEvent.click(cancel);
    expect(onCancel).toHaveBeenCalledOnce();
    expect(within(part()).getByRole("link", { name: "Open table" })).toHaveAttribute(
      "href",
      "/tables/i-1"
    );
    const resume = within(part()).getByRole("button", { name: "Resume upload" });
    expect(resume).toBeDisabled();
    expect(resume).toHaveAccessibleDescription("Not in this browser.");
    vi.unstubAllGlobals();
  });

  it("shows a pending action as busy", () => {
    render(
      uploadPage({ actions: [{ label: "Cancel transfer", onSelect: vi.fn(), pending: true }] })
    );
    const cancel = within(part()).getByRole("button", { name: "Cancel transfer" });
    expect(cancel).toBeDisabled();
    expect(cancel).toHaveAttribute("aria-busy", "true");
  });

  it("rejects more than three actions", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const action = (label: string) => ({ label, onSelect: vi.fn() });
    expect(() =>
      render(
        uploadPage({ actions: [action("One"), action("Two"), action("Three"), action("Four")] })
      )
    ).toThrow(/at most 3 actions/);
    error.mockRestore();
  });

  it("shows loading and not found in place of the status, and hides the result with them", () => {
    const values = [{ label: "Report", value: "everything" }];
    const progress = { label: "Uploading", percent: 10 };
    const view = render(uploadPage({ loading: true, values, progress }));
    expect(within(part()).getByRole("status")).toHaveTextContent("Loading");
    expect(within(part()).queryByText("everything")).not.toBeInTheDocument();
    expect(within(part()).queryByRole("progressbar")).not.toBeInTheDocument();

    view.rerender(
      uploadPage({
        notFound: "This transfer does not exist.",
        values,
        progress,
        actions: [{ label: "Start another transfer", onSelect: vi.fn() }],
      })
    );
    expect(within(part()).getByRole("status")).toHaveTextContent("This transfer does not exist.");
    expect(within(part()).queryByText("everything")).not.toBeInTheDocument();
    expect(within(part()).queryByRole("progressbar")).not.toBeInTheDocument();
    // The way out stays.
    expect(within(part()).getByRole("button", { name: "Start another transfer" })).toBeEnabled();
  });

  it("shows a load failure with a retry, and a failure of the operation without one", () => {
    const onRetry = vi.fn();
    const view = render(
      uploadPage({ error: { message: "The transfer could not be loaded.", onRetry } })
    );
    expect(within(part()).getByRole("alert")).toHaveTextContent(
      "The transfer could not be loaded."
    );
    fireEvent.click(within(part()).getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledOnce();

    view.rerender(
      uploadPage({ error: { message: "It could not be loaded.", onRetry, retrying: true } })
    );
    expect(within(part()).getByRole("button", { name: "Retry" })).toBeDisabled();

    view.rerender(
      uploadPage({
        status: { kind: "error", label: "Failed" },
        error: { message: "Incompatible runtime." },
      })
    );
    expect(within(part()).getByRole("alert")).toHaveTextContent("Incompatible runtime.");
    expect(within(part()).queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();
  });

  it("is empty, with a live region waiting, before anything has happened", () => {
    render(uploadPage({}));
    expect(within(part()).getByRole("status")).toBeEmptyDOMElement();
    expect(within(part()).queryByRole("button")).not.toBeInTheDocument();
  });

  it("cannot be used while its step is inactive", () => {
    render(uploadPage({ actions: [{ label: "Upload snapshot", onSelect: vi.fn() }] }, true));
    expect(within(part()).getByRole("button", { name: "Upload snapshot" })).toBeDisabled();
  });
});

describe("Operation, after the button", () => {
  function page(operation: Partial<OperationProps> & { started: boolean }) {
    return (
      <CreatePage
        title="Export for Antfly Lite"
        cancelHref="/backups"
        submit={{ label: "Start export" }}
        onSubmit={vi.fn()}
      >
        <Step title="Start">
          <p>What the snapshot contains.</p>
        </Step>
        <Operation title="Download" waiting="Nothing yet." {...operation} />
      </CreatePage>
    );
  }
  const section = () => document.querySelector('[data-slot="create-operation"]') as HTMLElement;

  it("shows only the waiting sentence until it starts, whatever else it is given", () => {
    render(
      page({
        started: false,
        status: { kind: "ok", label: "Ready" },
        progress: { label: "Exporting", percent: 50 },
        values: [{ label: "Checksum", value: "abc123" }],
        actions: [{ label: "Download snapshot", onSelect: vi.fn() }],
        error: { message: "Should not show." },
      })
    );

    expect(within(section()).getByRole("status")).toHaveTextContent("Nothing yet.");
    expect(section()).not.toHaveTextContent("Ready");
    expect(section()).not.toHaveTextContent("abc123");
    expect(section()).not.toHaveTextContent("Should not show.");
    expect(within(section()).queryByRole("progressbar")).not.toBeInTheDocument();
    expect(within(section()).queryByRole("button")).not.toBeInTheDocument();
  });

  it("can show measured progress, as an operation inside a step does", () => {
    render(
      page({
        started: true,
        status: { kind: "info", label: "Exporting" },
        progress: { label: "Exporting", percent: 61 },
      })
    );
    expect(within(section()).getByRole("progressbar", { name: "Exporting" })).toHaveAttribute(
      "aria-valuenow",
      "61"
    );
    expect(section()).toHaveTextContent("Exporting: 61%");
  });
});
