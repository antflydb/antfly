import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { usePageBreadcrumb } from "./breadcrumb";
import { Danger, DangerAction, SettingsPage, SettingsSection } from "./index";

function NameSection({ onSave }: { onSave: (name: string) => void }) {
  const saved = "Production";
  const [name, setName] = useState(saved);
  return (
    <SettingsSection
      title="Name"
      dirty={name !== saved}
      onSave={() => onSave(name)}
      saveLabel="Save name"
    >
      <input aria-label="Instance name" value={name} onChange={(e) => setName(e.target.value)} />
    </SettingsSection>
  );
}
NameSection.consoleSection = SettingsSection.consoleSection;

describe("SettingsPage", () => {
  it("enables a section's Save only when something changed", () => {
    const onSave = vi.fn();
    render(
      <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
        <NameSection onSave={onSave} />
      </SettingsPage>
    );

    const save = screen.getByRole("button", { name: "Save name" });
    expect(save).toBeDisabled();
    expect(save).toHaveAttribute("data-variant", "outline");

    fireEvent.change(screen.getByLabelText("Instance name"), { target: { value: "Docs" } });
    expect(save).toBeEnabled();
    fireEvent.click(save);
    expect(onSave).toHaveBeenCalledWith("Docs");

    fireEvent.change(screen.getByLabelText("Instance name"), { target: { value: "Production" } });
    expect(save).toBeDisabled();
  });

  it("gives each section its own form and Save button", () => {
    render(
      <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
        <SettingsSection title="Name" dirty={false} onSave={vi.fn()} saveLabel="Save name">
          <input aria-label="Instance name" />
        </SettingsSection>
        <SettingsSection title="Updates" dirty onSave={vi.fn()} saveLabel="Save updates">
          <input aria-label="Update policy" />
        </SettingsSection>
      </SettingsPage>
    );

    expect(screen.getAllByRole("form")).toHaveLength(2);
    expect(screen.getByRole("button", { name: "Save name" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Save updates" })).toBeEnabled();
    expect(screen.getByRole("link", { name: "Back to Production" })).toHaveAttribute("href", "/i");
  });

  it("replaces the controls with the reason and current values when unavailable", () => {
    render(
      <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
        <SettingsSection
          title="Capacity"
          dirty={false}
          onSave={vi.fn()}
          unavailable={{
            reason: "Capacity can be changed once the instance is ready.",
            currentValues: [{ label: "Size", value: "Small" }],
          }}
        >
          <input aria-label="Size" />
        </SettingsSection>
      </SettingsPage>
    );

    expect(
      screen.getByText("Capacity can be changed once the instance is ready.")
    ).toBeInTheDocument();
    expect(screen.getByText("Small")).toBeInTheDocument();
    expect(screen.queryByLabelText("Size")).not.toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("offers the steps that leave for another site, in a row under the current values of a section that cannot be changed", () => {
    const onSelect = vi.fn();
    const onOther = vi.fn();
    const { rerender } = render(
      <SettingsPage title="Cluster settings">
        <SettingsSection
          title="Access policy"
          dirty={false}
          onSave={vi.fn()}
          unavailable={{
            reason: "Finish setup at Northwind first.",
            currentValues: [{ label: "Access policy", value: "Optional" }],
            leave: [
              { label: "Open Northwind", onSelect },
              { label: "Open Contoso", onSelect: onOther },
            ],
          }}
        >
          <input aria-label="Require approval" />
        </SettingsSection>
      </SettingsPage>
    );

    // A settings page that is a sidebar item has no object to go back to.
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
    expect(screen.getByRole("heading", { level: 1 })).toHaveTextContent("Cluster settings");
    expect(screen.getByText("Optional")).toBeInTheDocument();
    expect(screen.queryByLabelText("Require approval")).not.toBeInTheDocument();
    // The steps are the section's only controls, and they are buttons, never links.
    expect(screen.getAllByRole("button").map((button) => button.textContent)).toEqual([
      "Open Northwind",
      "Open Contoso",
    ]);
    fireEvent.click(screen.getByRole("button", { name: "Open Northwind" }));
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(onOther).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Open Contoso" }));
    expect(onOther).toHaveBeenCalledTimes(1);

    rerender(
      <SettingsPage title="Cluster settings">
        <SettingsSection
          title="Access policy"
          dirty={false}
          onSave={vi.fn()}
          unavailable={{
            reason: "Finish setup at Northwind first.",
            currentValues: [],
            leave: [
              {
                label: "Open Northwind",
                onSelect,
                pending: true,
                error: "The provider's page could not be opened. Try again.",
              },
            ],
          }}
        >
          <input aria-label="Require approval" />
        </SettingsSection>
      </SettingsPage>
    );
    expect(screen.getByRole("button", { name: "Open Northwind" })).toBeDisabled();
    expect(screen.getByRole("alert")).toHaveTextContent(
      "The provider's page could not be opened. Try again."
    );
  });

  it("names what the object sits under before the object in the breadcrumb", () => {
    function Trail() {
      return (
        <output data-testid="trail">
          {JSON.stringify(usePageBreadcrumb(window.location.pathname))}
        </output>
      );
    }
    render(
      <>
        <SettingsPage
          title="Privacy settings"
          back={{ label: "Privacy", href: "/tables/orders/privacy" }}
          parents={[{ label: "orders", href: "/tables/orders" }]}
        >
          <NameSection onSave={() => {}} />
        </SettingsPage>
        <Trail />
      </>
    );
    expect(JSON.parse(screen.getByTestId("trail").textContent ?? "null")).toEqual([
      { label: "orders", href: "/tables/orders" },
      { label: "Privacy", href: "/tables/orders/privacy" },
      { label: "Privacy settings" },
    ]);
  });

  it("puts the danger section last whatever order the page lists it in", () => {
    render(
      <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
        <Danger>
          <DangerAction
            title="Delete instance"
            consequence="All data, backups and keys of this instance are deleted."
            action={{ label: "Delete instance", onSelect: vi.fn() }}
          />
        </Danger>
        <SettingsSection title="Name" dirty={false} onSave={vi.fn()}>
          <input aria-label="Instance name" />
        </SettingsSection>
      </SettingsPage>
    );

    const headings = screen.getAllByRole("heading", { level: 2 }).map((h) => h.textContent);
    expect(headings).toEqual(["Name", "Danger zone"]);
  });

  it("rejects children that are not settings sections", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
          <table />
        </SettingsPage>
      )
    ).toThrow(/SettingsPage accepts only/);
    quiet.mockRestore();
  });
});

describe("SettingsSection", () => {
  afterEach(() => {
    window.location.hash = "";
  });

  function page(section: React.ReactNode) {
    return (
      <SettingsPage title="Instance settings" back={{ label: "Production", href: "/i" }}>
        {section}
      </SettingsPage>
    );
  }
  const sectionOf = (title: string) =>
    screen.getByRole("heading", { level: 2, name: title }).closest("section") as HTMLElement;

  it("has its anchor as its ID, so another page can link to it", () => {
    render(
      page(
        <>
          <SettingsSection title="Name" dirty={false} onSave={vi.fn()}>
            <input aria-label="Instance name" />
          </SettingsSection>
          <SettingsSection
            title="Backup schedule"
            anchor="backup-schedule"
            dirty={false}
            onSave={vi.fn()}
          >
            <input aria-label="Time" />
          </SettingsSection>
        </>
      )
    );

    expect(sectionOf("Backup schedule")).toHaveAttribute("id", "backup-schedule");
    expect(document.getElementById("backup-schedule")).toBe(sectionOf("Backup schedule"));
    // A section without an anchor has no ID and is not a tab stop of any kind.
    expect(sectionOf("Name")).not.toHaveAttribute("id");
    expect(sectionOf("Name")).not.toHaveAttribute("tabindex");
  });

  it("comes into view and takes focus when the address arrives at its anchor", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    window.location.hash = "#browser-access";
    render(
      page(
        <>
          <SettingsSection
            title="Backup schedule"
            anchor="backup-schedule"
            dirty={false}
            onSave={vi.fn()}
          >
            <input aria-label="Time" />
          </SettingsSection>
          <SettingsSection
            title="Browser access"
            anchor="browser-access"
            dirty={false}
            onSave={vi.fn()}
          >
            <input aria-label="Origins" />
          </SettingsSection>
        </>
      )
    );

    expect(sectionOf("Browser access")).toHaveFocus();
    expect(scrollIntoView).toHaveBeenCalledOnce();
    expect(scrollIntoView.mock.instances[0]).toBe(sectionOf("Browser access"));
    // It can take focus from a script, and is not in the tab order.
    expect(sectionOf("Browser access")).toHaveAttribute("tabindex", "-1");
  });

  it("stays where it is when the address names no section, or another one", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const section = (
      <SettingsSection
        title="Backup schedule"
        anchor="backup-schedule"
        dirty={false}
        onSave={vi.fn()}
      >
        <input aria-label="Time" />
      </SettingsSection>
    );

    const first = render(page(section));
    expect(scrollIntoView).not.toHaveBeenCalled();
    expect(sectionOf("Backup schedule")).not.toHaveFocus();
    first.unmount();

    window.location.hash = "#capacity";
    render(page(section));
    expect(scrollIntoView).not.toHaveBeenCalled();
    expect(sectionOf("Backup schedule")).not.toHaveFocus();
  });

  it("comes into view on arrival when it cannot be changed, too", () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    window.location.hash = "#capacity";
    render(
      page(
        <SettingsSection
          title="Capacity"
          anchor="capacity"
          dirty={false}
          onSave={vi.fn()}
          unavailable={{
            reason: "A Lite instance has one size.",
            currentValues: [{ label: "CPU", value: "1 CPU" }],
          }}
        >
          <input aria-label="CPUs" />
        </SettingsSection>
      )
    );

    const section = sectionOf("Capacity");
    expect(section).toHaveAttribute("id", "capacity");
    expect(section).toHaveFocus();
    expect(scrollIntoView).toHaveBeenCalledOnce();
    expect(section).toHaveTextContent("1 CPU");
    expect(within(section).queryByRole("button")).not.toBeInTheDocument();
  });

  it("shows what the object is now as read-only rows above the form", () => {
    render(
      page(
        <SettingsSection
          title="Updates"
          dirty={false}
          onSave={vi.fn()}
          facts={[
            { label: "Antfly version", value: "v0.3.1" },
            { label: "Rollout", value: "Up to date" },
          ]}
        >
          <input aria-label="Update policy" />
        </SettingsSection>
      )
    );

    const section = sectionOf("Updates");
    const terms = [...section.querySelectorAll("dt")].map((term) => term.textContent);
    expect(terms).toEqual(["Antfly version", "Rollout"]);
    expect(section.querySelector("dd")).toHaveTextContent("v0.3.1");
    const list = section.querySelector("dl") as HTMLElement;
    const form = within(section).getByRole("form");
    expect(list.compareDocumentPosition(form) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(form).not.toContainElement(list);
  });

  it("states what saving costs before the button", () => {
    render(
      page(
        <SettingsSection
          title="Capacity"
          dirty
          onSave={vi.fn()}
          saveLabel="Apply capacity"
          note="Saving restarts the table. Queries wait about a minute."
        >
          <input aria-label="CPUs" />
        </SettingsSection>
      )
    );

    const note = screen.getByText("Saving restarts the table. Queries wait about a minute.");
    const save = screen.getByRole("button", { name: "Apply capacity" });
    expect(note.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(save).toBeEnabled();
  });

  it("holds a changed form with the reason beside the button, and does not save it", () => {
    const onSave = vi.fn();
    render(
      page(
        <SettingsSection
          title="Capacity"
          dirty
          onSave={onSave}
          saveLabel="Apply capacity"
          saveUnavailableReason="Checking this change."
        >
          <input aria-label="CPUs" />
        </SettingsSection>
      )
    );

    const save = screen.getByRole("button", { name: "Apply capacity" });
    expect(save).toBeDisabled();
    expect(save).toHaveAccessibleDescription("Checking this change.");
    // Enter in a field submits the form, which is held all the same.
    fireEvent.submit(screen.getByRole("form"));
    expect(onSave).not.toHaveBeenCalled();
  });

  it("runs a preview that is worked out only when asked, on what its own fields hold", () => {
    const onRun = vi.fn();
    const onSave = vi.fn();
    render(
      page(
        <SettingsSection
          title="Policy"
          dirty
          onSave={onSave}
          preview={{
            title: "Scan sample",
            sentence: "What this policy finds in a few documents.",
            fields: <input aria-label="Document keys" />,
            run: { label: "Scan sample", onSelect: onRun },
          }}
        >
          <input aria-label="Fields" />
        </SettingsSection>
      )
    );
    const preview = screen.getByRole("region", { name: "Scan sample" });
    expect(within(preview).getByLabelText("Document keys")).toBeInTheDocument();
    const run = within(preview).getByRole("button", { name: "Scan sample" });
    expect(run).toHaveAttribute("data-variant", "outline");
    // The button works the preview out, and never saves the section.
    expect(run).toHaveAttribute("type", "button");
    fireEvent.click(run);
    expect(onRun).toHaveBeenCalledTimes(1);
    expect(onSave).not.toHaveBeenCalled();
  });

  it("holds the preview's button with its reason", () => {
    render(
      page(
        <SettingsSection
          title="Policy"
          dirty={false}
          onSave={() => {}}
          preview={{
            title: "Scan sample",
            run: {
              label: "Scan sample",
              onSelect: () => {},
              unavailableReason: "Enter the fields to inspect.",
            },
          }}
        >
          <input aria-label="Fields" />
        </SettingsSection>
      )
    );
    expect(screen.getByRole("button", { name: "Scan sample" })).toBeDisabled();
    expect(screen.getByText("Enter the fields to inspect.")).toBeInTheDocument();
  });

  it("keeps the form readable for a person who may not save it, with the reason beside Save", () => {
    const onSave = vi.fn();
    const onClear = vi.fn();
    render(
      page(
        <SettingsSection
          title="Schema"
          dirty={false}
          onSave={onSave}
          saveLabel="Save schema"
          saveDeniedReason="Only a person with the Admin permission on this table can change it."
          secondaryAction={{ label: "Clear schema", onSelect: onClear }}
        >
          <input aria-label="Default document type" defaultValue="article" />
        </SettingsSection>
      )
    );

    // The value is shown, and the control cannot be used.
    const field = screen.getByLabelText("Default document type");
    expect(field).toHaveValue("article");
    expect(field).toBeDisabled();
    // The reason needs no change to the form to be shown.
    const save = screen.getByRole("button", { name: "Save schema" });
    expect(save).toBeDisabled();
    expect(save).toHaveAccessibleDescription(
      "Only a person with the Admin permission on this table can change it."
    );
    const clear = screen.getByRole("button", { name: "Clear schema" });
    expect(clear).toBeDisabled();
    expect(
      screen.getAllByText("Only a person with the Admin permission on this table can change it.")
    ).toHaveLength(1);
    fireEvent.submit(screen.getByRole("form"));
    fireEvent.click(clear);
    expect(onSave).not.toHaveBeenCalled();
    expect(onClear).not.toHaveBeenCalled();
  });

  it("does not save a changed form for a person who may not save it", () => {
    const onSave = vi.fn();
    render(
      page(
        <SettingsSection
          title="Schema"
          dirty
          onSave={onSave}
          saveDeniedReason="Ask an administrator."
        >
          <input aria-label="Default document type" />
        </SettingsSection>
      )
    );
    expect(screen.getByRole("button", { name: "Save changes" })).toBeDisabled();
    fireEvent.submit(screen.getByRole("form"));
    expect(onSave).not.toHaveBeenCalled();
  });

  it("says nothing about why a form cannot be saved until it has changed", () => {
    render(
      page(
        <SettingsSection
          title="Capacity"
          dirty={false}
          onSave={vi.fn()}
          saveLabel="Apply capacity"
          saveUnavailableReason="Checking this change."
        >
          <input aria-label="CPUs" />
        </SettingsSection>
      )
    );

    const save = screen.getByRole("button", { name: "Apply capacity" });
    expect(save).toBeDisabled();
    expect(save).not.toHaveAccessibleDescription();
    expect(screen.queryByText("Checking this change.")).not.toBeInTheDocument();
  });

  it("has one plain button after Save for the action that takes the setting back", () => {
    const onClear = vi.fn();
    const view = render(
      page(
        <SettingsSection
          title="Roll out a specific build"
          dirty={false}
          onSave={vi.fn()}
          saveLabel="Set target"
          secondaryAction={{ label: "Clear target", onSelect: onClear }}
        >
          <input aria-label="Image" />
        </SettingsSection>
      )
    );

    const save = screen.getByRole("button", { name: "Set target" });
    const clear = screen.getByRole("button", { name: "Clear target" });
    expect(clear).toHaveAttribute("data-variant", "outline");
    expect(clear).toHaveAttribute("type", "button");
    expect(save.compareDocumentPosition(clear) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // It does not wait for the form to change, and it does not submit the form.
    expect(save).toBeDisabled();
    fireEvent.click(clear);
    expect(onClear).toHaveBeenCalledOnce();

    view.rerender(
      page(
        <SettingsSection
          title="Roll out a specific build"
          dirty={false}
          onSave={vi.fn()}
          saveLabel="Set target"
          secondaryAction={{
            label: "Clear target",
            onSelect: onClear,
            unavailableReason: "No target is set.",
          }}
        >
          <input aria-label="Image" />
        </SettingsSection>
      )
    );
    const held = screen.getByRole("button", { name: "Clear target" });
    expect(held).toBeDisabled();
    expect(held).toHaveAccessibleDescription("No target is set.");
  });

  it("takes only an action for the secondary button, never an address", () => {
    render(
      page(
        <SettingsSection
          title="Roll out a specific build"
          dirty={false}
          onSave={vi.fn()}
          saveLabel="Set target"
          // @ts-expect-error A secondary action acts on this page and has no address to lead to.
          secondaryAction={{ label: "Clear target", href: "/elsewhere" }}
        >
          <input aria-label="Image" />
        </SettingsSection>
      )
    );
    expect(screen.queryByRole("link", { name: "Clear target" })).toBeNull();
    expect(screen.getByRole("button", { name: "Clear target" })).toHaveAttribute("type", "button");
  });

  it("shows a check that failed above the button, with a retry, and holds Save", () => {
    const onSave = vi.fn();
    const onRetry = vi.fn();
    const section = (dirty: boolean, retrying = false) =>
      page(
        <SettingsSection
          title="Capacity"
          dirty={dirty}
          onSave={onSave}
          saveLabel="Apply capacity"
          saveUnavailableReason="Checking this change."
          checkError={{
            message: "The change could not be checked. Try again.",
            onRetry,
            retrying,
          }}
        >
          <input aria-label="CPUs" />
        </SettingsSection>
      );
    const view = render(section(true));

    expect(screen.getByRole("alert")).toHaveTextContent(
      "The change could not be checked. Try again."
    );
    const save = screen.getByRole("button", { name: "Apply capacity" });
    expect(save).toBeDisabled();
    // The alert says why, so the line beside the button is not shown as well.
    expect(save).not.toHaveAccessibleDescription();
    expect(screen.queryByText("Checking this change.")).toBeNull();
    fireEvent.submit(save.closest("form") as HTMLFormElement);
    expect(onSave).not.toHaveBeenCalled();

    const retry = screen.getByRole("button", { name: "Retry" });
    expect(retry).toHaveAttribute("type", "button");
    fireEvent.click(retry);
    expect(onRetry).toHaveBeenCalledOnce();
    expect(onSave).not.toHaveBeenCalled();

    view.rerender(section(true, true));
    expect(screen.getByRole("button", { name: "Retry" })).toBeDisabled();

    // Nothing is checked for a form that has not changed, so nothing is reported.
    view.rerender(section(false));
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("holds only its form and its save button, never a link to another page", () => {
    render(
      page(
        <SettingsSection title="Browser access" dirty={false} onSave={vi.fn()}>
          <input aria-label="Origins" />
        </SettingsSection>
      )
    );

    expect(within(sectionOf("Browser access")).queryByRole("link")).toBeNull();
  });

  it("shows a load failure with a retry in place of the controls", () => {
    const onRetry = vi.fn();
    const view = render(
      page(
        <SettingsSection
          title="Backup schedule"
          anchor="backup-schedule"
          dirty
          onSave={vi.fn()}
          saveLabel="Save backup schedule"
          loadError={{ message: "The backup schedule could not be loaded. Try again.", onRetry }}
        >
          <input aria-label="Time" />
        </SettingsSection>
      )
    );

    const section = sectionOf("Backup schedule");
    expect(section).toHaveAttribute("id", "backup-schedule");
    expect(within(section).getByRole("alert")).toHaveTextContent(
      "The backup schedule could not be loaded. Try again."
    );
    expect(screen.queryByLabelText("Time")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Save backup schedule" })).not.toBeInTheDocument();
    fireEvent.click(within(section).getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledOnce();

    view.rerender(
      page(
        <SettingsSection
          title="Backup schedule"
          dirty
          onSave={vi.fn()}
          loadError={{ message: "It could not be loaded.", onRetry, retrying: true }}
        >
          <input aria-label="Time" />
        </SettingsSection>
      )
    );
    expect(screen.getByRole("button", { name: "Retry" })).toBeDisabled();
  });

  it("shows why the last save failed, above the button", () => {
    render(
      page(
        <SettingsSection
          title="Name"
          dirty
          onSave={vi.fn()}
          saveLabel="Save name"
          error="The name could not be saved. Try again."
        >
          <input aria-label="Instance name" />
        </SettingsSection>
      )
    );

    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("The name could not be saved. Try again.");
    const save = screen.getByRole("button", { name: "Save name" });
    expect(alert.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("ties each Retry to the message it retries", () => {
    render(
      page(
        <>
          <SettingsSection
            title="Backup schedule"
            dirty={false}
            onSave={vi.fn()}
            loadError={{ message: "The backup schedule could not be loaded.", onRetry: vi.fn() }}
          >
            <input aria-label="Time" />
          </SettingsSection>
          <SettingsSection
            title="Capacity"
            dirty
            onSave={vi.fn()}
            checkError={{ message: "The change could not be checked.", onRetry: vi.fn() }}
            preview={{
              title: "Preview on three documents",
              error: { message: "The preview could not be worked out.", onRetry: vi.fn() },
            }}
          >
            <input aria-label="CPUs" />
          </SettingsSection>
        </>
      )
    );
    // Three buttons carry the same word. Each is described by its own message.
    const retries = screen.getAllByRole("button", { name: "Retry" });
    expect(retries).toHaveLength(3);
    expect(retries[0]).toHaveAccessibleDescription("The backup schedule could not be loaded.");
    expect(retries[1]).toHaveAccessibleDescription("The preview could not be worked out.");
    expect(retries[2]).toHaveAccessibleDescription("The change could not be checked.");
  });

  it("blocks the fields and the button while it saves", () => {
    const onSave = vi.fn();
    render(
      page(
        <SettingsSection title="Name" dirty saving onSave={onSave} saveLabel="Save name">
          <input aria-label="Instance name" />
        </SettingsSection>
      )
    );

    const save = screen.getByRole("button", { name: "Save name" });
    expect(save).toBeDisabled();
    expect(save).toHaveAttribute("aria-busy", "true");
    expect(screen.getByLabelText("Instance name")).toBeDisabled();
    fireEvent.submit(screen.getByRole("form"));
    expect(onSave).not.toHaveBeenCalled();
  });
});
