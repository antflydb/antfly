import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  listHref,
  PageInRange,
  pageBeforeEnd,
  pageCountOf,
  pageParam,
  readPage,
  wholeListPage,
} from "./index";
import { navigate, TestConsole } from "./test-support/console";

const address = (query: string) => new URLSearchParams(query);

describe("pageParam", () => {
  it("takes a page that is a positive whole number, and nothing else", () => {
    expect(pageParam("1")).toBe(1);
    expect(pageParam("42")).toBe(42);
    for (const refused of ["0", "-1", "1.5", "abc", "3abc", "", " 2", "2e3", "1e3", "01"]) {
      expect(pageParam(refused)).toBeNull();
    }
    // A number too large to be a page is never sent to the API as an offset.
    expect(pageParam("99999999999")).toBeNull();
    expect(pageParam(null)).toBeNull();
  });

  it("reads the page of an address, and says when the address names something that is not one", () => {
    expect(readPage(address(""))).toEqual({ page: 1, invalid: false });
    expect(readPage(address("page=3"))).toEqual({ page: 3, invalid: false });
    expect(readPage(address("page=3abc"))).toEqual({ page: 1, invalid: true });
    expect(readPage(address("page=99999999999"))).toEqual({ page: 1, invalid: true });
  });
});

describe("a list the API pages", () => {
  it("goes to the last page when the total is known, and back one page when it is not", () => {
    expect(pageBeforeEnd(9, 45, 20)).toBe(3);
    expect(pageBeforeEnd(9, 0, 20)).toBe(1);
    expect(pageBeforeEnd(9, null, 20)).toBe(8);
    expect(pageBeforeEnd(2, null, 20)).toBe(1);
    expect(pageCountOf(45, 20)).toBe(3);
    expect(pageCountOf(0, 20)).toBe(1);
    expect(pageCountOf(null, 20)).toBeNull();
  });

  it("writes page links one way: page 1 is the plain address", () => {
    expect(listHref("/keys", { page: 1 })).toBe("/keys");
    expect(listHref("/keys", { page: 3 })).toBe("/keys?page=3");
    expect(listHref("/keys", { page: 2, filters: new URLSearchParams("table=orders") })).toBe(
      "/keys?table=orders&page=2"
    );
  });
});

describe("wholeListPage", () => {
  it("shows the page the address asks for when the list has it", () => {
    expect(wholeListPage(address("page=2"), 45, 20)).toEqual({
      page: 2,
      pageCount: 3,
      outOfRange: false,
    });
    expect(wholeListPage(address(""), 45, 20)).toEqual({
      page: 1,
      pageCount: 3,
      outOfRange: false,
    });
  });

  it("shows the last page for a page past the end, and says the address is wrong", () => {
    expect(wholeListPage(address("page=9"), 45, 20)).toEqual({
      page: 3,
      pageCount: 3,
      outOfRange: true,
    });
    expect(wholeListPage(address("page=0"), 45, 20).outOfRange).toBe(true);
    expect(wholeListPage(address("page=many"), 45, 20)).toMatchObject({
      page: 1,
      outOfRange: true,
    });
  });

  it("leaves the address alone while the list has no rows, which may be a list not yet loaded", () => {
    expect(wholeListPage(address("page=9"), 0, 20)).toEqual({
      page: 1,
      pageCount: 1,
      outOfRange: false,
    });
  });
});

describe("PageInRange", () => {
  it("rewrites the address to the page that is shown, and only when it is out of range", () => {
    const { rerender } = render(
      <TestConsole>
        <PageInRange outOfRange={false} href="/keys?page=3" />
      </TestConsole>
    );
    expect(navigate).not.toHaveBeenCalled();
    rerender(
      <TestConsole>
        <PageInRange outOfRange href="/keys?page=3" />
      </TestConsole>
    );
    // The address is replaced, so Back does not return to a page the list does not have.
    expect(navigate).toHaveBeenCalledWith("/keys?page=3", { replace: true });
  });
});

describe("the paging helpers", () => {
  const isClientModule = (source: string) => /^\s*["']use client["']/.test(source);

  const read = (file: string) => readFileSync(resolve(__dirname, file), "utf8");

  it("are not a client module, so a server component can call them", () => {
    const pagingSource = read("paging.ts");
    const pageInRangeSource = read("page-in-range.tsx");
    expect(isClientModule(pagingSource)).toBe(false);
    expect(pagingSource).not.toMatch(/from "react"|from "\.\/provider"/);
    // The one part that needs the browser is a client module of its own.
    expect(isClientModule(pageInRangeSource)).toBe(true);
  });
});
