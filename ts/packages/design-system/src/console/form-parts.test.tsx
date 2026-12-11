import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import {
  CreatePage,
  FormField,
  JsonEditable,
  RecordsTable,
  RepeatingGroup,
  SettingsPage,
  SettingsSection,
  type SettingsSectionProps,
  Step,
} from "./index";

interface Field {
  id: string;
  name: string;
}

function Fields({
  initial = [{ id: "f1", name: "title" }],
  min,
  max,
  empty,
}: {
  initial?: Field[];
  min?: number;
  max?: number;
  empty?: string;
}) {
  const [fields, setFields] = useState(initial);
  return (
    <RepeatingGroup
      label="Fields"
      noun="field"
      items={fields}
      itemKey={(field) => field.id}
      itemName={(field, index) => field.name || `field ${index + 1}`}
      onAdd={() => setFields((all) => [...all, { id: `f${all.length + 1}`, name: "" }])}
      onRemove={(index) => setFields((all) => all.filter((_, at) => at !== index))}
      min={min}
      max={max}
      empty={empty}
    >
      {(field, index) => (
        <input
          aria-label="Field name"
          value={field.name}
          onChange={(event) =>
            setFields((all) =>
              all.map((each, at) => (at === index ? { ...each, name: event.target.value } : each))
            )
          }
        />
      )}
    </RepeatingGroup>
  );
}

describe("FormField", () => {
  it("is the design system's field, with the label tied to the control it is given", () => {
    render(<FormField label="Statement">{(control) => <textarea {...control} />}</FormField>);
    const control = screen.getByLabelText("Statement");
    expect(control.tagName).toBe("TEXTAREA");
    expect(control).not.toHaveAttribute("aria-describedby");
    expect(control).not.toHaveAttribute("aria-invalid");
    expect(control.closest('[data-slot="field"]')).not.toBeNull();
    expect(screen.getByText("Statement")).toHaveAttribute("data-slot", "field-label");
  });

  it("ties the line and the error to the control, and marks it as wrong", () => {
    render(
      <FormField label="Chunk size" description="In characters." error="Enter a number.">
        {(control) => <input {...control} />}
      </FormField>
    );
    const control = screen.getByLabelText("Chunk size");
    expect(control).toHaveAttribute("aria-invalid", "true");
    expect(control).toHaveAccessibleDescription("In characters. Enter a number.");
    expect(screen.getByRole("alert")).toHaveTextContent("Enter a number.");
  });

  it("labels a control that has an id of its own", () => {
    render(
      <FormField label="Topic" htmlFor="topic">
        <input id="topic" />
      </FormField>
    );
    expect(screen.getByLabelText("Topic")).toHaveAttribute("id", "topic");
  });
});

describe("RepeatingGroup", () => {
  it("is a row of inputs for each item, a remove on each, and one add after the last", () => {
    render(
      <Fields
        initial={[
          { id: "f1", name: "title" },
          { id: "f2", name: "body" },
        ]}
      />
    );
    const rows = within(screen.getByRole("list", { name: "Fields" })).getAllByRole("listitem");
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(within(row).getByRole("textbox", { name: "Field name" })).toBeVisible();
      expect(within(row).getByRole("button")).toHaveTextContent("Remove field");
    }
    // Each remove button is named for its row.
    expect(screen.getByRole("button", { name: "Remove field: title" })).toBeVisible();
    expect(screen.getByRole("button", { name: "Remove field: body" })).toBeVisible();
    const add = screen.getByRole("button", { name: "Add field" });
    expect(
      (rows[1] as HTMLElement).compareDocumentPosition(add) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    // Neither button submits the form around the group.
    expect(add).toHaveAttribute("type", "button");
    expect(screen.getByRole("button", { name: "Remove field: body" })).toHaveAttribute(
      "type",
      "button"
    );
  });

  it("moves the focus to a row that is added, and to the add button when one is removed", async () => {
    const user = userEvent.setup();
    render(<Fields />);

    await user.click(screen.getByRole("button", { name: "Add field" }));
    const inputs = screen.getAllByRole("textbox", { name: "Field name" });
    expect(inputs).toHaveLength(2);
    expect(inputs[1]).toHaveFocus();

    await user.click(screen.getByRole("button", { name: "Remove field: title" }));
    expect(screen.getAllByRole("textbox", { name: "Field name" })).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Add field" })).toHaveFocus();
  });

  it("states its limits at the control", () => {
    render(
      <Fields
        initial={[
          { id: "f1", name: "title" },
          { id: "f2", name: "body" },
        ]}
        min={2}
        max={2}
      />
    );
    const add = screen.getByRole("button", { name: "Add field" });
    expect(add).toBeDisabled();
    expect(add).toHaveAccessibleDescription("A group holds at most 2.");
    const remove = screen.getByRole("button", { name: "Remove field: title" });
    expect(remove).toBeDisabled();
    // The minimum is said where Remove is held, once for the group.
    expect(remove).toHaveAccessibleDescription("A group holds at least 2.");
    expect(screen.getByRole("button", { name: "Remove field: body" })).toHaveAccessibleDescription(
      "A group holds at least 2."
    );
    expect(screen.getAllByText("A group holds at least 2.")).toHaveLength(1);
  });

  it("says no minimum while a row can still be removed", () => {
    render(
      <Fields
        initial={[
          { id: "f1", name: "title" },
          { id: "f2", name: "body" },
        ]}
        min={1}
      />
    );
    expect(screen.queryByText(/at least/)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Remove field: title" })).toBeEnabled();
  });

  it("does not move the focus for a change of length that its own buttons did not make", async () => {
    const user = userEvent.setup();
    const one = [{ id: "f1", name: "title" }];
    const three = [...one, { id: "f2", name: "body" }, { id: "f3", name: "tags" }];
    const group = (items: Field[]) => (
      <>
        <input aria-label="Table name" />
        <RepeatingGroup
          label="Fields"
          noun="field"
          items={items}
          itemKey={(field) => field.id}
          itemName={(field) => field.name}
          // The page refuses the add: the list stays as it was.
          onAdd={() => {}}
          onRemove={() => {}}
        >
          {(field) => <input aria-label="Field name" defaultValue={field.name} />}
        </RepeatingGroup>
      </>
    );
    const { rerender } = render(group(one));
    await user.click(screen.getByRole("button", { name: "Add field" }));
    await user.click(screen.getByRole("textbox", { name: "Table name" }));
    // Later the page loads more fields while the person is typing elsewhere.
    rerender(group(three));
    expect(screen.getByRole("textbox", { name: "Table name" })).toHaveFocus();
  });

  it("says one sentence when it has no items", () => {
    render(<Fields initial={[]} empty="No fields yet. Documents are indexed whole." />);
    expect(screen.getByText("No fields yet. Documents are indexed whole.")).toBeVisible();
    expect(screen.queryByRole("list")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add field" })).toBeEnabled();
  });

  it("is created with the rest of a create step, by the page's one button", async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn();
    render(
      <CreatePage
        title="Create table"
        cancelHref="/tables"
        submit={{ label: "Create table" }}
        onSubmit={onSubmit}
      >
        <Step title="Schema">
          <Fields />
        </Step>
      </CreatePage>
    );
    await user.click(screen.getByRole("button", { name: "Add field" }));
    await user.click(screen.getByRole("button", { name: "Remove field: title" }));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(screen.getAllByRole("button", { name: /^Create/ })).toHaveLength(1);
    await user.click(screen.getByRole("button", { name: "Create table" }));
    expect(onSubmit).toHaveBeenCalledTimes(1);
  });

  it("is saved with the rest of a settings section, by its one Save button", async () => {
    const user = userEvent.setup();
    const onSave = vi.fn();
    render(
      <SettingsPage title="Table settings" back={{ label: "orders", href: "/tables/orders" }}>
        <SettingsSection title="Schema" dirty onSave={onSave} saveLabel="Save schema">
          <Fields />
        </SettingsSection>
      </SettingsPage>
    );
    await user.click(screen.getByRole("button", { name: "Add field" }));
    expect(onSave).not.toHaveBeenCalled();
    const section = screen.getByRole("region", { name: "Schema" });
    expect(within(section).getAllByRole("button", { name: /^Save/ })).toHaveLength(1);
    await user.click(screen.getByRole("button", { name: "Save schema" }));
    expect(onSave).toHaveBeenCalledTimes(1);
  });
});

describe("JsonEditable", () => {
  function Schema({ canShow = () => true }: { canShow?: (json: string) => boolean }) {
    const [editing, setEditing] = useState(false);
    const [json, setJson] = useState('{\n  "name": "orders"\n}');
    const [refused, setRefused] = useState<string | null>(null);
    return (
      <JsonEditable
        label="Schema"
        editing={editing}
        onEditingChange={(next) => {
          if (!next && !canShow(json)) {
            setRefused("The form cannot show nested fields. Remove them, or keep editing as JSON.");
            return;
          }
          setRefused(null);
          setEditing(next);
        }}
        json={json}
        onJsonChange={(next) => {
          setJson(next);
          setRefused(null);
        }}
        refused={refused}
      >
        <input aria-label="Table name" defaultValue="orders" />
      </JsonEditable>
    );
  }

  it("has one switch, off at first, with the form's fields shown", () => {
    render(<Schema />);
    const toggle = screen.getByRole("switch", { name: "Edit as JSON" });
    expect(toggle).toHaveAttribute("aria-checked", "false");
    expect(screen.getByRole("textbox", { name: "Table name" })).toBeVisible();
    expect(screen.queryByRole("textbox", { name: "Schema as JSON" })).not.toBeInTheDocument();
  });

  it("shows the same values in a code editor when switched on", async () => {
    const user = userEvent.setup();
    render(<Schema />);
    await user.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    const editor = screen.getByRole("textbox", { name: "Schema as JSON" });
    expect(editor).toHaveValue('{\n  "name": "orders"\n}');
    expect(editor).toHaveClass("font-mono");
    expect(editor).toHaveAttribute("spellcheck", "false");
    expect(screen.queryByRole("textbox", { name: "Table name" })).not.toBeInTheDocument();
  });

  it("refuses to switch back with JSON the form cannot show, in place, with the reason", async () => {
    const user = userEvent.setup();
    render(<Schema canShow={(json) => !json.includes("nested")} />);
    const toggle = screen.getByRole("switch", { name: "Edit as JSON" });
    await user.click(toggle);
    fireEvent.change(screen.getByRole("textbox", { name: "Schema as JSON" }), {
      target: { value: '{ "nested": {} }' },
    });

    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-checked", "true");
    expect(screen.getByRole("alert")).toHaveTextContent(
      "The form cannot show nested fields. Remove them, or keep editing as JSON."
    );
    expect(toggle).toHaveAccessibleDescription(/The form cannot show nested fields/);
    // The editor and what was typed stay.
    expect(screen.getByRole("textbox", { name: "Schema as JSON" })).toHaveValue('{ "nested": {} }');

    fireEvent.change(screen.getByRole("textbox", { name: "Schema as JSON" }), {
      target: { value: '{ "name": "orders" }' },
    });
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-checked", "false");
    expect(screen.getByRole("textbox", { name: "Table name" })).toBeVisible();
  });

  it("says at the editor why the JSON cannot be used", () => {
    render(
      <JsonEditable
        label="Schema"
        editing
        onEditingChange={vi.fn()}
        json="{"
        onJsonChange={vi.fn()}
        error="The JSON ends before it is complete."
      >
        <input aria-label="Table name" />
      </JsonEditable>
    );
    const editor = screen.getByRole("textbox", { name: "Schema as JSON" });
    expect(editor).toHaveAttribute("aria-invalid", "true");
    expect(editor).toHaveAccessibleDescription("The JSON ends before it is complete.");
  });
});

describe("SettingsSection preview", () => {
  function section(preview: SettingsSectionProps["preview"], onSave = vi.fn()) {
    return (
      <SettingsPage title="Table settings" back={{ label: "orders", href: "/tables/orders" }}>
        <SettingsSection
          title="Chunking"
          dirty
          onSave={onSave}
          saveLabel="Save chunking"
          preview={preview}
        >
          <input aria-label="Chunk size" />
        </SettingsSection>
      </SettingsPage>
    );
  }
  const content = (
    <RecordsTable
      label="Preview"
      rows={[{ id: "d1", now: "4 chunks", after: "9 chunks" }]}
      rowKey={(row) => row.id}
      columns={[
        { header: "Now", cell: (row) => row.now },
        { header: "After saving", cell: (row) => row.after },
      ]}
    />
  );

  it("sits after the fields and before Save, under its own heading", () => {
    render(
      section({
        title: "Preview on three documents",
        sentence: "How these documents would be split.",
        content,
      })
    );
    const preview = screen.getByRole("region", { name: "Preview on three documents" });
    const field = screen.getByRole("textbox", { name: "Chunk size" });
    const save = screen.getByRole("button", { name: "Save chunking" });
    expect(field.compareDocumentPosition(preview) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(preview.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(preview).toHaveTextContent("How these documents would be split.");
    expect(within(preview).getByRole("cell", { name: "9 chunks" })).toBeVisible();
    // The preview changes nothing: it has no control of its own.
    expect(within(preview).queryByRole("button")).not.toBeInTheDocument();
  });

  it("shows a skeleton while it is worked out, and Save does not wait for it", () => {
    const onSave = vi.fn();
    render(section({ title: "Preview", loading: true, content }, onSave));
    const preview = screen.getByRole("region", { name: "Preview" });
    expect(preview).toHaveAttribute("aria-busy", "true");
    expect(within(preview).getByRole("status", { name: "Loading" })).toBeVisible();
    expect(within(preview).queryByRole("table")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Save chunking" }));
    expect(onSave).toHaveBeenCalledTimes(1);
  });

  it("shows an error with a retry in its place when it could not be worked out", () => {
    const onRetry = vi.fn();
    render(
      section({
        title: "Preview",
        error: { message: "The preview could not be worked out.", onRetry },
        content,
      })
    );
    const preview = screen.getByRole("region", { name: "Preview" });
    expect(within(preview).getByRole("alert")).toHaveTextContent(
      "The preview could not be worked out."
    );
    fireEvent.click(within(preview).getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Save chunking" })).toBeEnabled();
  });

  it("is absent from a section that has none", () => {
    render(section(undefined));
    expect(screen.queryByRole("region", { name: /Preview/ })).not.toBeInTheDocument();
  });
});
