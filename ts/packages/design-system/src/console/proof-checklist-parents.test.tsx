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
        title="Transfer ownership to Alex Rivera?"
        consequence="Alex Rivera becomes the owner."
        confirmLabel="Transfer ownership"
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
    fireEvent.click(screen.getByRole("button", { name: "Transfer ownership" }));
    expect(onConfirm).toHaveBeenCalledWith({ password: "hunter2" });
  });

  it("does not confirm while the password is empty", () => {
    const { onConfirm } = renderDialog();
    const confirm = screen.getByRole("button", { name: "Transfer ownership" });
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
        title="Transfer ownership?"
        consequence="The owner changes."
        confirmLabel="Transfer ownership"
        proof="password"
        proofOptional
        proofHelp="Enter your password, or leave this empty if you confirmed with your device."
        onConfirm={onConfirm}
      />
    );
    expect(screen.getByLabelText("Your password")).toHaveAccessibleDescription(
      "Enter your password, or leave this empty if you confirmed with your device."
    );
    fireEvent.click(screen.getByRole("button", { name: "Transfer ownership" }));
    expect(onConfirm).toHaveBeenCalledWith({ password: "" });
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
      title: "Transfer ownership?",
      consequence: "They become the owner.",
      confirmLabel: "Transfer ownership",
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
      title: "Transfer ownership?",
      consequence: "The owner changes.",
      confirmLabel: "Transfer ownership",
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
  { value: "u1", label: "Alex Rivera", detail: "alex@example.com" },
  { value: "u2", label: "Priya Natarajan", detail: "priya@example.com" },
  { value: "u3", label: "Sam Okafor", detail: "sam@example.com" },
];

function Checklist({ options = OPTIONS }: { options?: typeof OPTIONS }) {
  const [selected, setSelected] = useState<string[]>([]);
  return (
    <>
      <StepChecklist
        label="Members to add"
        noun={{ one: "member", many: "members" }}
        options={options}
        selected={selected}
        onChange={setSelected}
        empty="Everyone is already in this group."
      />
      <div data-testid="selected">{selected.join(",")}</div>
    </>
  );
}

describe("StepChecklist", () => {
  it("lists labelled options with a count, and checks several", () => {
    render(<Checklist />);
    const group = screen.getByRole("group", { name: "Members to add" });
    expect(within(group).getAllByRole("checkbox")).toHaveLength(3);
    const alex = screen.getByRole("checkbox", { name: "Alex Rivera" });
    expect(alex).toHaveAccessibleDescription("alex@example.com");
    expect(screen.getByRole("status")).toHaveTextContent("0 of 3 members selected");

    fireEvent.click(screen.getByRole("checkbox", { name: "Sam Okafor" }));
    fireEvent.click(alex);
    // The order of the options is kept, whatever order they were checked in.
    expect(screen.getByTestId("selected")).toHaveTextContent("u1,u3");
    expect(screen.getByRole("status")).toHaveTextContent("2 of 3 members selected");
    fireEvent.click(alex);
    expect(screen.getByTestId("selected")).toHaveTextContent("u3");
  });

  it("narrows the options with the search field and keeps what was checked", () => {
    render(<Checklist />);
    fireEvent.click(screen.getByRole("checkbox", { name: "Alex Rivera" }));
    const search = screen.getByRole("searchbox", { name: "Search members" });
    fireEvent.change(search, { target: { value: "PRIYA@" } });
    expect(screen.getAllByRole("checkbox")).toHaveLength(1);
    expect(screen.getByRole("checkbox", { name: "Priya Natarajan" })).toBeVisible();
    // The same status says how many the search left, then how many are checked.
    expect(screen.getAllByRole("status")).toHaveLength(1);
    expect(screen.getByRole("status")).toHaveTextContent(
      "1 of 3 members shown. 1 of 3 members selected"
    );

    fireEvent.change(search, { target: { value: "nobody" } });
    expect(screen.getByText("No members match this search.")).toBeVisible();
    expect(screen.getByRole("status")).toHaveTextContent("0 of 3 members shown.");
    fireEvent.change(search, { target: { value: "" } });
    expect(screen.getByRole("status")).not.toHaveTextContent("shown");
    expect(screen.getByRole("checkbox", { name: "Alex Rivera" })).toBeChecked();
  });

  it("says so in one sentence when there is nothing to choose from", () => {
    render(<Checklist options={[]} />);
    expect(screen.getByText("Everyone is already in this group.")).toBeVisible();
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
          title="Add members"
          parents={[{ label: "Engineering", href: "/groups/g1" }]}
          cancelHref="/groups/g1"
          submit={{ label: "Add members" }}
          onSubmit={vi.fn()}
        >
          <Step title="Members">
            <p>Fields</p>
          </Step>
        </CreatePage>
      </>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent("Engineering / Add members");
  });
});

describe("Related with nothing to list", () => {
  const table = (rows: Array<{ id: string }>) => (
    <LinkTable
      label="Members"
      rows={rows}
      rowKey={(row) => row.id}
      href={(row) => `/m/${row.id}`}
      name={(row) => row.id}
    />
  );

  it("shows its one sentence when it has one, and is omitted when it has not", () => {
    const { rerender } = render(
      <DetailPage title="Engineering">
        <Related
          title="Members"
          empty="No members yet. Add members to give them this group's access."
        >
          {table([])}
        </Related>
      </DetailPage>
    );
    expect(screen.getByRole("heading", { level: 2, name: "Members" })).toBeVisible();
    expect(
      screen.getByText("No members yet. Add members to give them this group's access.")
    ).toBeVisible();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();

    rerender(
      <DetailPage title="Engineering">
        <Related title="Members">{table([])}</Related>
      </DetailPage>
    );
    expect(screen.queryByRole("heading", { level: 2, name: "Members" })).not.toBeInTheDocument();
  });
});
