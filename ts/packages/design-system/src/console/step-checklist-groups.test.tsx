import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { StepChecklist, type StepChecklistGroupedOption, type StepChecklistOption } from "./index";

const OPTIONS: StepChecklistGroupedOption[] = [
  {
    value: "table.read",
    label: "See tables",
    detail: "api.table.read",
    group: "Tables",
  },
  { value: "backups.read", label: "See backups", detail: "api.backups.read", group: "Backups" },
  {
    value: "table.update",
    label: "Change tables",
    detail: "api.table.update",
    group: "Tables",
  },
  {
    value: "backups.write",
    label: "Create backups",
    detail: "api.backups.write",
    group: "Backups",
  },
  {
    value: "inference",
    label: "Call inference",
    detail: "api.inference.invoke",
    group: "Inference",
  },
];

function Checklist({
  options = OPTIONS,
  initial = [],
  detailIsData = true,
  disabled = false,
}: {
  options?: StepChecklistOption[] | StepChecklistGroupedOption[];
  initial?: string[];
  detailIsData?: boolean;
  disabled?: boolean;
}) {
  const [selected, setSelected] = useState<string[]>(initial);
  return (
    <>
      <StepChecklist
        label="Permissions"
        noun={{ one: "permission", many: "permissions" }}
        options={options}
        selected={selected}
        onChange={setSelected}
        empty="There are no permissions to choose from."
        detailIsData={detailIsData}
        disabled={disabled}
      />
      <div data-testid="selected">{selected.join(",")}</div>
    </>
  );
}

function groupNames(): Array<string | null> {
  return [...document.querySelectorAll('[data-slot="step-checklist-group"]')].map(
    (group) => group.querySelector("p")?.textContent ?? null
  );
}

function labelsIn(group: string): string[] {
  return within(screen.getByRole("group", { name: group }))
    .getAllByRole("checkbox")
    .map((checkbox) => document.querySelector(`label[for="${checkbox.id}"]`)?.textContent ?? "");
}

describe("StepChecklist with groups", () => {
  it("shows the options of one group together under its heading, in the order the groups first appear", () => {
    render(<Checklist />);
    expect(groupNames()).toEqual(["Tables", "Backups", "Inference"]);
    expect(labelsIn("Tables")).toEqual(["See tables", "Change tables"]);
    expect(labelsIn("Backups")).toEqual(["See backups", "Create backups"]);
    expect(labelsIn("Inference")).toEqual(["Call inference"]);
    // Every group is inside the one set of options the checklist names.
    const all = screen.getByRole("group", { name: "Permissions" });
    expect(within(all).getAllByRole("checkbox")).toHaveLength(5);
    expect(within(all).getAllByRole("group")).toHaveLength(3);
  });

  it("names each group for assistive technology by its visible heading", () => {
    render(<Checklist />);
    const group = screen.getByRole("group", { name: "Backups" });
    expect(group).toHaveAttribute("data-slot", "step-checklist-group");
    expect(within(group).getByText("Backups")).toBeVisible();
    expect(within(group).getByRole("list")).toBeInTheDocument();
    expect(within(group).getAllByRole("listitem")).toHaveLength(2);
  });

  it("gives every checkbox its own label and detail, across the groups", () => {
    render(<Checklist />);
    for (const option of OPTIONS) {
      const checkbox = screen.getByRole("checkbox", { name: option.label });
      expect(checkbox).toHaveAccessibleDescription(option.detail);
    }
    const ids = screen.getAllByRole("checkbox").map((checkbox) => checkbox.id);
    expect(new Set(ids).size).toBe(5);
  });

  it("keeps the order of the options in what is selected, whatever group they were checked in", () => {
    render(<Checklist />);
    fireEvent.click(screen.getByRole("checkbox", { name: "Call inference" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "Create backups" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "See tables" }));
    expect(screen.getByTestId("selected")).toHaveTextContent("table.read,backups.write,inference");
    expect(screen.getByRole("status")).toHaveTextContent("3 of 5 permissions selected");

    fireEvent.click(screen.getByRole("checkbox", { name: "Create backups" }));
    expect(screen.getByTestId("selected")).toHaveTextContent("table.read,inference");
    expect(screen.getByRole("status")).toHaveTextContent("2 of 5 permissions selected");
  });

  it("shows what is selected as checked, in its group", () => {
    render(<Checklist initial={["backups.read", "inference"]} />);
    expect(screen.getByRole("checkbox", { name: "See backups" })).toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Call inference" })).toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Create backups" })).not.toBeChecked();
    expect(screen.getByRole("status")).toHaveTextContent("2 of 5 permissions selected");
  });

  it("leaves out the heading of a group a search hides all of, and keeps what was checked", () => {
    render(<Checklist />);
    fireEvent.click(screen.getByRole("checkbox", { name: "Call inference" }));
    const search = screen.getByRole("searchbox", { name: "Search permissions" });

    fireEvent.change(search, { target: { value: "backups" } });
    expect(groupNames()).toEqual(["Backups"]);
    expect(labelsIn("Backups")).toEqual(["See backups", "Create backups"]);
    expect(screen.getByRole("status")).toHaveTextContent(
      "2 of 5 permissions shown. 1 of 5 permissions selected"
    );

    // The detail is searched as well as the label.
    fireEvent.change(search, { target: { value: "TABLE.UPDATE" } });
    expect(groupNames()).toEqual(["Tables"]);
    expect(labelsIn("Tables")).toEqual(["Change tables"]);

    fireEvent.change(search, { target: { value: "nothing like this" } });
    expect(groupNames()).toEqual([]);
    expect(screen.getByText("No permissions match this search.")).toBeVisible();

    fireEvent.change(search, { target: { value: "" } });
    expect(groupNames()).toEqual(["Tables", "Backups", "Inference"]);
    expect(screen.getByRole("checkbox", { name: "Call inference" })).toBeChecked();
  });

  it("checks an option found by a search without losing the ones the search hides", () => {
    render(<Checklist initial={["table.read"]} />);
    fireEvent.change(screen.getByRole("searchbox", { name: "Search permissions" }), {
      target: { value: "inference" },
    });
    fireEvent.click(screen.getByRole("checkbox", { name: "Call inference" }));
    expect(screen.getByTestId("selected")).toHaveTextContent("table.read,inference");
  });

  it("sets a detail that is data in the mono face, and one that is not in the body face", () => {
    const { unmount } = render(<Checklist />);
    const data = screen.getByText("api.table.read");
    expect(data).toHaveClass("font-mono");
    expect(data).toHaveClass("text-xs");
    unmount();

    render(<Checklist detailIsData={false} />);
    const plain = screen.getByText("api.table.read");
    expect(plain).not.toHaveClass("font-mono");
    expect(plain).toHaveClass("text-sm");
  });

  it("disables the search field and every checkbox of every group", () => {
    render(<Checklist disabled />);
    expect(screen.getByRole("searchbox", { name: "Search permissions" })).toBeDisabled();
    for (const checkbox of screen.getAllByRole("checkbox")) expect(checkbox).toBeDisabled();
  });

  it("shows options that name no group as one plain list, with no group headings", () => {
    render(
      <Checklist options={OPTIONS.map(({ value, label, detail }) => ({ value, label, detail }))} />
    );
    expect(groupNames()).toEqual([]);
    const all = screen.getByRole("group", { name: "Permissions" });
    expect(within(all).queryByRole("group")).not.toBeInTheDocument();
    expect(within(all).getAllByRole("list")).toHaveLength(1);
    expect(within(all).getAllByRole("checkbox")).toHaveLength(5);
  });

  it("says so in one sentence when there is nothing to choose from", () => {
    render(<Checklist options={[]} />);
    expect(screen.getByText("There are no permissions to choose from.")).toBeVisible();
    expect(screen.queryByRole("searchbox")).not.toBeInTheDocument();
    expect(groupNames()).toEqual([]);
  });
});
