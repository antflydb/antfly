import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { beforeEach, describe, expect, it } from "vitest";
import { LinkTable, ListFilter, ListPage, readTextFilter, sortList } from "./index";
import { navigate, TestConsole } from "./test-support/console";

beforeEach(() => {
  navigate.mockClear();
});

describe("readTextFilter", () => {
  const address = (query: string) => new URLSearchParams(query);

  it("reads the text, and matches without regard to case or surrounding spaces", () => {
    const filter = readTextFilter(address("q=+Open"));
    expect(filter.text).toBe(" Open");
    expect(filter.active).toBe(true);
    expect(filter.matches("openai.api_key")).toBe(true);
    expect(filter.matches("cohere.api_key")).toBe(false);
    expect(filter.matches(null)).toBe(false);
  });

  it("matches everything when the address holds no text", () => {
    const filter = readTextFilter(address("sort=name"));
    expect(filter.active).toBe(false);
    expect(filter.matches("anything")).toBe(true);
    expect(filter.matches(null)).toBe(true);
    expect(filter.params.toString()).toBe("");
  });

  it("writes other text under the same name, and removes the name for no text", () => {
    const filter = readTextFilter(address("q=open"));
    expect(filter.params.toString()).toBe("q=open");
    expect(filter.with("co").toString()).toBe("q=co");
    expect(filter.with("").toString()).toBe("");
    expect(filter.with("   ").toString()).toBe("");
  });

  it("reads a filter under another name and keeps the list's other filters", () => {
    const others = new URLSearchParams("kind=server");
    const filter = readTextFilter(address("name=prod&kind=server"), "name", others);
    expect(filter.text).toBe("prod");
    expect(filter.params.toString()).toBe("kind=server&name=prod");
    expect(filter.with("").toString()).toBe("kind=server");
  });

  it("composes with the order and the page: a change of text keeps the order and starts at page 1", () => {
    const params = address("q=a&sort=name&dir=desc&page=3");
    const filter = readTextFilter(params);
    const sorted = sortList(
      ["a", "b"],
      { name: (row: string) => row },
      params,
      "/keys",
      filter.params
    );
    expect(sorted.hrefForPage(2)).toBe("/keys?q=a&sort=name&dir=desc&page=2");
    expect(sorted.hrefForFilters(filter.with("ab"))).toBe("/keys?q=ab&sort=name&dir=desc");
    expect(sorted.hrefForFilters(filter.with(""))).toBe("/keys?sort=name&dir=desc");
  });
});

describe("ListFilter", () => {
  interface Key {
    name: string;
  }
  const keys: Key[] = [{ name: "staging" }, { name: "production" }, { name: "analytics" }];

  function Keys({ address }: { address: URL }) {
    const filter = readTextFilter(address.searchParams);
    const sorted = sortList(
      keys.filter((key) => filter.matches(key.name)),
      { name: (key) => key.name },
      address.searchParams,
      "/keys",
      filter.params
    );
    return (
      <ListPage
        title="Keys"
        empty="No keys yet. A key lets a program use the API."
        filtered={filter.active}
        filters={
          <ListFilter
            label="Name"
            value={filter.text}
            hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
          />
        }
      >
        <LinkTable
          label="Keys"
          rows={sorted.rows}
          rowKey={(key) => key.name}
          href={(key) => `/keys/${key.name}`}
          name={(key) => key.name}
          sort={sorted.sort}
        />
      </ListPage>
    );
  }

  it("has a visible label and narrows the list as text is typed", async () => {
    const user = userEvent.setup();
    render(<TestConsole initial="/keys">{(address) => <Keys address={address} />}</TestConsole>);

    expect(screen.getByText("Name", { selector: "label" })).toBeVisible();
    const field = screen.getByRole("searchbox", { name: "Name" });
    await user.type(field, "prod");

    expect(field).toHaveValue("prod");
    expect(screen.getByRole("link", { name: "production" })).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "staging" })).toBeNull();
  });

  it("keeps the text in the address, in place of the entry before it", async () => {
    const user = userEvent.setup();
    render(
      <TestConsole initial="/keys?sort=name&dir=desc&page=2">
        {(address) => <Keys address={address} />}
      </TestConsole>
    );

    await user.type(screen.getByRole("searchbox", { name: "Name" }), "an");
    expect(navigate).toHaveBeenLastCalledWith("/keys?q=an&sort=name&dir=desc", { replace: true });

    await user.clear(screen.getByRole("searchbox", { name: "Name" }));
    expect(navigate).toHaveBeenLastCalledWith("/keys?sort=name&dir=desc", { replace: true });
  });

  it("says nothing matches when the text leaves no rows, and keeps the field", async () => {
    render(
      <TestConsole initial="/keys?q=zzz">{(address) => <Keys address={address} />}</TestConsole>
    );
    expect(screen.getByText("Nothing matches these filters.")).toBeVisible();
    expect(screen.getByRole("searchbox", { name: "Name" })).toHaveValue("zzz");
  });

  it("takes up a change of address that was not typed", () => {
    function Page() {
      const [value, setValue] = useState("first");
      return (
        <>
          <ListFilter label="Name" value={value} hrefFor={(text) => `/keys?q=${text}`} />
          <button type="button" onClick={() => setValue("")}>
            Clear from outside
          </button>
        </>
      );
    }
    render(
      <TestConsole>
        <Page />
      </TestConsole>
    );
    expect(screen.getByRole("searchbox", { name: "Name" })).toHaveValue("first");
    act(() => {
      fireEvent.click(screen.getByRole("button", { name: "Clear from outside" }));
    });
    expect(screen.getByRole("searchbox", { name: "Name" })).toHaveValue("");
  });

  it("keeps a leading space while it is still being typed", async () => {
    const user = userEvent.setup();
    render(<TestConsole initial="/keys">{(address) => <Keys address={address} />}</TestConsole>);
    const field = screen.getByRole("searchbox", { name: "Name" });
    await user.type(field, " s");
    expect(field).toHaveValue(" s");
    expect(screen.getByRole("link", { name: "staging" })).toBeInTheDocument();
  });
});
