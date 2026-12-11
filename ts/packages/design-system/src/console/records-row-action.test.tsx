import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { RecordsTable } from "./index";

describe("RecordsTable with a row action", () => {
  interface Grant {
    resource: string;
    type: string;
  }
  const grants: Grant[] = [
    { resource: "orders", type: "Read" },
    { resource: "invoices", type: "Write" },
  ];
  const columns = [
    { header: "Resource", cell: (grant: Grant) => grant.resource },
    { header: "Permission", cell: (grant: Grant) => grant.type },
  ];

  it("gives each row the one button, named for its row", async () => {
    const user = userEvent.setup();
    const onSelect = vi.fn();
    render(
      <RecordsTable
        label="Permissions"
        rows={grants}
        rowKey={(grant) => grant.resource}
        columns={columns}
        rowAction={(grant) => ({
          label: "Remove permission",
          rowName: `${grant.type} on ${grant.resource}`,
          onSelect: () => onSelect(grant.resource),
        })}
      />
    );

    const buttons = screen.getAllByRole("button");
    expect(buttons).toHaveLength(2);
    expect(buttons[0]).toHaveTextContent("Remove permission");
    await user.click(screen.getByRole("button", { name: "Remove permission: Write on invoices" }));
    expect(onSelect).toHaveBeenCalledWith("invoices");
    expect(screen.getByRole("columnheader", { name: "Actions" })).toBeInTheDocument();
  });

  it("shows the button disabled with its reason, and no button on a row that has none", () => {
    render(
      <RecordsTable
        label="Permissions"
        rows={grants}
        rowKey={(grant) => grant.resource}
        columns={columns}
        rowAction={(grant) =>
          grant.resource === "orders"
            ? {
                label: "Remove permission",
                rowName: "Read on orders",
                onSelect: () => {},
                unavailableReason: "Only an administrator can remove a permission.",
              }
            : null
        }
      />
    );
    const button = screen.getByRole("button", { name: "Remove permission: Read on orders" });
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription("Only an administrator can remove a permission.");
    expect(screen.getAllByRole("button")).toHaveLength(1);
  });

  it("has no actions column unless the table is given a row action", () => {
    render(
      <RecordsTable
        label="Permissions"
        rows={grants}
        rowKey={(grant) => grant.resource}
        columns={columns}
      />
    );
    expect(screen.queryByRole("columnheader", { name: "Actions" })).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("keeps the action at the right edge while the other columns scroll", () => {
    render(
      <RecordsTable
        label="Permissions"
        rows={grants}
        rowKey={(grant) => grant.resource}
        columns={columns}
        rowAction={(grant) => ({
          label: "Remove permission",
          rowName: `${grant.type} on ${grant.resource}`,
          onSelect: () => {},
        })}
      />
    );

    const cells = screen.getAllByRole("button").map((button) => button.closest("td"));
    expect(cells).toHaveLength(2);
    for (const cell of cells) expect(cell).toHaveClass("sticky", "right-0", "bg-background");
    expect(screen.getByRole("columnheader", { name: "Actions" })).toHaveClass("sticky", "right-0");
    // A column of data scrolls with the table.
    expect(screen.getByRole("columnheader", { name: "Resource" })).not.toHaveClass("sticky");
  });
});
