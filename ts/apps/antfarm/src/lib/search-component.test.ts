import { describe, expect, it } from "vitest";
import {
  componentCode,
  componentParam,
  componentProblem,
  componentSpec,
  emptyComponentForm,
  readComponentForm,
  readComponentView,
  searchComponentPath,
} from "./search-component";

const AT = { url: "http://antfly.test/db/v1", table: "docs" };

describe("the form of a search component", () => {
  it("needs a field to search in text mode and a vector index in semantic mode", () => {
    const form = emptyComponentForm();
    expect(componentProblem(form)).toBe("Enter a field to search.");
    expect(componentProblem({ ...form, searchFields: "title" })).toBeNull();
    expect(componentProblem({ ...form, semantic: true })).toBe("Choose a vector index to search.");
    expect(
      componentProblem({ ...form, semantic: true, vectorIndexes: ["by_meaning"], limit: "500" })
    ).toBe("Enter the result limit as a number from 1 to 100.");
  });

  it("checks the numbers and the facets it shows", () => {
    const form = { ...emptyComponentForm(), searchFields: "title" };
    expect(componentProblem({ ...form, autosuggest: true, autosuggestLimit: "0" })).toBe(
      "Enter the most suggestions as a number from 1 to 50."
    );
    expect(componentProblem({ ...form, itemsPerPage: "x" })).toBe(
      "Enter the results on a page as a number from 1 to 100."
    );
    expect(componentProblem({ ...form, itemsPerPage: "x", showResults: false })).toBeNull();
    const facets = [{ id: "f", title: "Category", field: "" }];
    expect(componentProblem({ ...form, facets })).toBe(
      "Enter a title and a field for every facet."
    );
    expect(componentProblem({ ...form, facets, showFacets: false })).toBeNull();
  });

  it("is kept in the address and read back", () => {
    const form = {
      ...emptyComponentForm(),
      searchFields: "title, body",
      thumbnailSize: "large" as const,
      facets: [{ id: "f", title: "Category", field: "category" }],
    };
    const path = searchComponentPath("docs", form, "code");
    const params = new URLSearchParams(path.slice(path.indexOf("?")));
    expect(readComponentView(params)).toBe("code");
    const read = readComponentForm(params);
    expect(read && componentParam(read)).toBe(componentParam(form));
    expect(readComponentForm(new URLSearchParams("component=%7B"))).toBeNull();
    expect(readComponentForm(new URLSearchParams(""))).toBeNull();
    expect(
      readComponentForm(
        new URLSearchParams(`component=${JSON.stringify({ limit: 7, semantic: 1 })}`)
      )
    ).toMatchObject({ limit: "5", semantic: false });
  });
});

describe("the code of a search component", () => {
  it("draws a text search with pages, facets and suggestions", () => {
    const spec = componentSpec(
      {
        ...emptyComponentForm(),
        searchFields: "title, body",
        autosuggest: true,
        autosuggestFields: "title",
        resultFields: "title",
        titleField: "title",
        thumbnails: true,
        thumbnailField: "image",
        thumbnailSize: "small",
        facets: [{ id: "f", title: "Category", field: "category" }],
      },
      AT
    );
    const code = componentCode(spec);
    expect(code).toContain(
      'import { Antfly, QueryBox, Facet, Results, Autosuggest } from "@antfly/components";'
    );
    expect(code).toContain('<Antfly url="http://antfly.test/db/v1" table="docs">');
    expect(code).toContain('fields={["title", "body"]}');
    expect(code).toContain("itemsPerPage={10}");
    expect(code).toContain('fields={["category"]}');
    expect(code).toContain('placeholder="Filter Category..."');
    expect(code).toContain("minChars={2}");
    expect(code).toContain('_source["image"]');
    expect(code).toContain("w-16 h-16");
  });

  it("draws a semantic search without pages", () => {
    const spec = componentSpec(
      { ...emptyComponentForm(), semantic: true, vectorIndexes: ["by_meaning"], limit: "7" },
      AT
    );
    const code = componentCode(spec);
    expect(code).toContain('semanticIndexes={["by_meaning"]}');
    expect(code).toContain("limit={7}");
    expect(code).not.toContain("itemsPerPage");
    expect(code).not.toContain("Facet");
    expect(code).toContain("Object.entries(_source)");
  });

  it("leaves out the results and the suggestions that are turned off or have nothing to read", () => {
    const spec = componentSpec(
      { ...emptyComponentForm(), searchFields: "title", showResults: false, autosuggest: true },
      AT
    );
    expect(spec.results).toBeNull();
    expect(spec.autosuggest).toBeNull();
    expect(componentCode(spec)).toContain('import { Antfly, QueryBox } from "@antfly/components";');
  });
});
