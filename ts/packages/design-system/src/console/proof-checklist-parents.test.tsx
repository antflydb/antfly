import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { usePageBreadcrumb } from "./breadcrumb";
import {
  ConfirmDialog,
  CreatePage,
  DetailPage,
  LinkTable,
  Related,
  Step,
  StepChecklist,
} from "./index";

describe("ConfirmDialog with proof of identity", () => {
  function renderDialog(onConfirm = vi.fn(), open = true) {
    const view = render(
      <ConfirmDialog
        open={open}
        onOpenChange={vi.fn()}
        title="Revoke key root?"
        consequence="Every client that signs in with this key is cut off."
        confirmLabel="Revoke key"
        proof="password"
        onConfirm={onConfirm}
      />
    );
    return { onConfirm, ...view };
  }

  it("asks for the password in one field, and says what it is for", () => {
    renderDialog();
    const dialog = screen.getByRole("alertdialog");
    const field = within(dialog).getByLabelText("Your password");
    expect(field).toHaveAttribute("type", "password");
    expect(field).toHaveAttribute("autocomplete", "current-password");
    expect(field).toHaveAccessibleDescription("Enter your password to confirm that it is you.");
    // It stays a confirmation: the proof is its only input.
    expect(dialog.querySelectorAll("input, textarea, select")).toHaveLength(1);
    expect(within(dialog).queryByRole("combobox")).not.toBeInTheDocument();
  });

  it("hands the password to the action", () => {
    const { onConfirm } = renderDialog();
    fireEvent.change(screen.getByLabelText("Your password"), { target: { value: "hunter2" } });
    fireEvent.click(screen.getByRole("button", { name: "Revoke key" }));
    expect(onConfirm).toHaveBeenCalledWith({ password: "hunter2" });
  });

  it("does not confirm while the password is empty", () => {
    const { onConfirm } = renderDialog();
    const confirm = screen.getByRole("button", { name: "Revoke key" });
    expect(confirm).toBeDisabled();
    fireEvent.keyDown(screen.getByLabelText("Your password"), { key: "Enter" });
    expect(onConfirm).not.toHaveBeenCalled();
  });

  it("confirms with an empty password when the app accepts something in its place", () => {
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Revoke key root?"
        consequence="Every client that signs in with this key is cut off."
        confirmLabel="Revoke key"
        proof="password"
        proofOptional
        proofHelp="Enter your password, or leave this empty if you confirmed with your device."
        onConfirm={onConfirm}
      />
    );
    expect(screen.getByLabelText("Your password")).toHaveAccessibleDescription(
      "Enter your password, or leave this empty if you confirmed with your device."
    );
    fireEvent.click(screen.getByRole("button", { name: "Revoke key" }));
    expect(onConfirm).toHaveBeenCalledWith({ password: "" });
  });

  it("refuses a proof that may be left empty without saying what is accepted in its place", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <ConfirmDialog
          open
          onOpenChange={vi.fn()}
          title="Revoke key root?"
          consequence="Every client that signs in with this key is cut off."
          confirmLabel="Revoke key"
          proof="password"
          proofOptional
          onConfirm={vi.fn()}
        />
      )
    ).toThrow(/proofHelp.*See DESIGN\.md\.$/);
    error.mockRestore();
  });

  it("confirms when Enter is pressed in the field", () => {
    const { onConfirm } = renderDialog();
    const field = screen.getByLabelText("Your password");
    fireEvent.change(field, { target: { value: "hunter2" } });
    fireEvent.keyDown(field, { key: "Enter" });
    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(onConfirm).toHaveBeenCalledWith({ password: "hunter2" });
  });

  it("shows a refusal at the field, moves focus there, and drops it when the field changes", () => {
    const props = {
      open: true,
      onOpenChange: vi.fn(),
      title: "Revoke key root?",
      consequence: "Every client that signs in with this key is cut off.",
      confirmLabel: "Revoke key",
      proof: "password" as const,
      onConfirm: vi.fn(),
    };
    const { rerender } = render(<ConfirmDialog {...props} />);
    const field = screen.getByLabelText("Your password");
    expect(field).not.toHaveAttribute("aria-invalid", "true");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();

    rerender(<ConfirmDialog {...props} proofError="That password is not correct." />);
    expect(screen.getByRole("alertdialog")).toBeVisible();
    expect(screen.getByRole("alert")).toHaveTextContent("That password is not correct.");
    expect(field).toHaveAttribute("aria-invalid", "true");
    expect(field).toHaveAccessibleDescription(
      "That password is not correct. Enter your password to confirm that it is you."
    );
    expect(field).toHaveFocus();

    fireEvent.change(field, { target: { value: "x" } });
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(field).not.toHaveAttribute("aria-invalid", "true");
  });

  it("forgets the password when the dialog closes", () => {
    const props = {
      onOpenChange: vi.fn(),
      title: "Revoke key root?",
      consequence: "Every client that signs in with this key is cut off.",
      confirmLabel: "Revoke key",
      proof: "password" as const,
      onConfirm: vi.fn(),
    };
    const { rerender } = render(<ConfirmDialog open {...props} />);
    fireEvent.change(screen.getByLabelText("Your password"), { target: { value: "hunter2" } });
    rerender(<ConfirmDialog open={false} {...props} />);
    rerender(<ConfirmDialog open {...props} />);
    expect(screen.getByLabelText("Your password")).toHaveValue("");
  });

  it("passes no proof for an ordinary confirmation, and shows no field", () => {
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={vi.fn()}
        title="Delete grant?"
        consequence="They lose this access immediately."
        confirmLabel="Delete grant"
        onConfirm={onConfirm}
      />
    );
    expect(screen.queryByLabelText("Your password")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Delete grant" }));
    expect(onConfirm).toHaveBeenCalledWith();
    expect(onConfirm.mock.calls[0]).toHaveLength(0);
  });
});

const OPTIONS = [
  { value: "t1", label: "orders", detail: "ord_2f9a" },
  { value: "t2", label: "products", detail: "prd_7c1e" },
  { value: "t3", label: "reviews", detail: "rev_b04d" },
];

function Checklist({ options = OPTIONS }: { options?: typeof OPTIONS }) {
  const [selected, setSelected] = useState<string[]>([]);
  return (
    <>
      <StepChecklist
        label="Tables to add"
        noun={{ one: "table", many: "tables" }}
        options={options}
        selected={selected}
        onChange={setSelected}
        empty="Every table is already in this backup."
      />
      <div data-testid="selected">{selected.join(",")}</div>
    </>
  );
}

describe("StepChecklist", () => {
  it("lists labelled options with a count, and checks several", () => {
    render(<Checklist />);
    const group = screen.getByRole("group", { name: "Tables to add" });
    expect(within(group).getAllByRole("checkbox")).toHaveLength(3);
    const orders = screen.getByRole("checkbox", { name: "orders" });
    expect(orders).toHaveAccessibleDescription("ord_2f9a");
    expect(screen.getByRole("status")).toHaveTextContent("0 of 3 tables selected");

    fireEvent.click(screen.getByRole("checkbox", { name: "reviews" }));
    fireEvent.click(orders);
    // The order of the options is kept, whatever order they were checked in.
    expect(screen.getByTestId("selected")).toHaveTextContent("t1,t3");
    expect(screen.getByRole("status")).toHaveTextContent("2 of 3 tables selected");
    fireEvent.click(orders);
    expect(screen.getByTestId("selected")).toHaveTextContent("t3");
  });

  it("narrows the options with the search field and keeps what was checked", () => {
    render(<Checklist />);
    fireEvent.click(screen.getByRole("checkbox", { name: "orders" }));
    const search = screen.getByRole("searchbox", { name: "Search tables" });
    fireEvent.change(search, { target: { value: "PRD_" } });
    expect(screen.getAllByRole("checkbox")).toHaveLength(1);
    expect(screen.getByRole("checkbox", { name: "products" })).toBeVisible();
    // The same status says how many the search left, then how many are checked.
    expect(screen.getAllByRole("status")).toHaveLength(1);
    expect(screen.getByRole("status")).toHaveTextContent(
      "1 of 3 tables shown. 1 of 3 tables selected"
    );

    fireEvent.change(search, { target: { value: "nobody" } });
    expect(screen.getByText("No tables match this search.")).toBeVisible();
    expect(screen.getByRole("status")).toHaveTextContent("0 of 3 tables shown.");
    fireEvent.change(search, { target: { value: "" } });
    expect(screen.getByRole("status")).not.toHaveTextContent("shown");
    expect(screen.getByRole("checkbox", { name: "orders" })).toBeChecked();
  });

  it("says so in one sentence when there is nothing to choose from", () => {
    render(<Checklist options={[]} />);
    expect(screen.getByText("Every table is already in this backup.")).toBeVisible();
    expect(screen.queryByRole("searchbox")).not.toBeInTheDocument();
  });
});

function Crumbs() {
  const trail = usePageBreadcrumb("/");
  return <div data-testid="trail">{(trail ?? []).map((crumb) => crumb.label).join(" / ")}</div>;
}

describe("CreatePage under a parent object", () => {
  it("names the parent before itself in the breadcrumb", () => {
    render(
      <>
        <Crumbs />
        <CreatePage
          title="Add tables"
          parents={[{ label: "Nightly", href: "/backups/b1" }]}
          cancelHref="/backups/b1"
          submit={{ label: "Add tables" }}
          onSubmit={vi.fn()}
        >
          <Step title="Tables">
            <p>Fields</p>
          </Step>
        </CreatePage>
      </>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent("Nightly / Add tables");
  });
});

describe("Related with nothing to list", () => {
  const table = (rows: Array<{ id: string }>) => (
    <LinkTable
      label="Tables"
      rows={rows}
      rowKey={(row) => row.id}
      href={(row) => `/tables/${row.id}`}
      name={(row) => row.id}
    />
  );

  it("shows its one sentence when it has one, and is omitted when it has not", () => {
    const { rerender } = render(
      <DetailPage title="Nightly">
        <Related
          title="Tables"
          empty="No tables yet. Add tables to keep copies of them in this backup."
        >
          {table([])}
        </Related>
      </DetailPage>
    );
    expect(screen.getByRole("heading", { level: 2, name: "Tables" })).toBeVisible();
    expect(
      screen.getByText("No tables yet. Add tables to keep copies of them in this backup.")
    ).toBeVisible();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();

    rerender(
      <DetailPage title="Nightly">
        <Related title="Tables">{table([])}</Related>
      </DetailPage>
    );
    expect(screen.queryByRole("heading", { level: 2, name: "Tables" })).not.toBeInTheDocument();
  });
});
