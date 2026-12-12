import ts from "typescript";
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
    expect(code).toContain('<Antfly url={"http://antfly.test/db/v1"} table={"docs"}>');
    expect(code).toContain('fields={["title", "body"]}');
    expect(code).toContain("itemsPerPage={10}");
    expect(code).toContain('fields={["category"]}');
    expect(code).toContain('placeholder={"Filter Category..."}');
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

/** The source parsed as TSX, with the syntax errors the parser met. */
function parse(code: string) {
  const file = ts.createSourceFile(
    "component.tsx",
    code,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX
  );
  const diagnostics = (file as unknown as { parseDiagnostics: ts.Diagnostic[] }).parseDiagnostics;
  return { file, diagnostics };
}

/** Every JSX element of a tag, opening or self-closing, in the order they appear. */
function elements(file: ts.SourceFile, tag: string): Array<ts.JsxOpeningLikeElement> {
  const found: ts.JsxOpeningLikeElement[] = [];
  const visit = (node: ts.Node) => {
    if (
      (ts.isJsxOpeningElement(node) || ts.isJsxSelfClosingElement(node)) &&
      node.tagName.getText(file) === tag
    ) {
      found.push(node);
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return found;
}

function attributeNames(element: ts.JsxOpeningLikeElement): string[] {
  return element.attributes.properties.map((property) =>
    ts.isJsxAttribute(property) ? property.name.getText() : "{...}"
  );
}

/** The string an attribute holds as an expression of one string literal, or undefined. */
function stringProp(element: ts.JsxOpeningLikeElement, name: string): string | undefined {
  for (const property of element.attributes.properties) {
    if (!ts.isJsxAttribute(property) || property.name.getText() !== name) continue;
    const value = property.initializer;
    if (
      value &&
      ts.isJsxExpression(value) &&
      value.expression &&
      ts.isStringLiteral(value.expression)
    ) {
      return value.expression.text;
    }
    return undefined;
  }
  return undefined;
}

/** The strings an attribute holds as an expression of one array of string literals, or undefined. */
function stringArrayProp(element: ts.JsxOpeningLikeElement, name: string): string[] | undefined {
  for (const property of element.attributes.properties) {
    if (!ts.isJsxAttribute(property) || property.name.getText() !== name) continue;
    const value = property.initializer;
    if (!value || !ts.isJsxExpression(value) || !value.expression) return undefined;
    const array = value.expression;
    if (!ts.isArrayLiteralExpression(array)) return undefined;
    if (!array.elements.every(ts.isStringLiteral)) return undefined;
    return array.elements.map((element) => (element as ts.StringLiteral).text);
  }
  return undefined;
}

const HOSTILE = [
  'Say "hi" onClick={() => alert(1)} x="',
  'back\\slash \\" and {braces} and <b>tags</b>',
  // biome-ignore lint/suspicious/noTemplateCurlyInString: the text a template would read is the point.
  "tick ` and ${window.x} and\nnew line",
  "</script><script>alert(1)</script>",
  "line\u2028separator\u2029paragraph",
];

describe("the code of a search component with any text in it", () => {
  const spec = componentSpec(
    {
      ...emptyComponentForm(),
      searchFields: HOSTILE.join(","),
      autosuggest: true,
      autosuggestFields: HOSTILE[0],
      resultFields: HOSTILE[1],
      titleField: HOSTILE[2],
      thumbnails: true,
      thumbnailField: HOSTILE[3],
      facets: HOSTILE.map((text, index) => ({ id: `f${index}`, title: text, field: text })),
    },
    { url: `http://antfly.test/"${HOSTILE[3]}`, table: HOSTILE[0] }
  );
  const code = componentCode(spec);

  it("parses as TSX without a syntax error", () => {
    const { diagnostics } = parse(code);
    expect(
      diagnostics.map((diagnostic) => ts.flattenDiagnosticMessageText(diagnostic.messageText, "\n"))
    ).toEqual([]);
  });

  it("gives each facet its title and field exactly, and no other props", () => {
    const { file } = parse(code);
    const facets = elements(file, "Facet");
    expect(facets).toHaveLength(spec.facets.length);
    facets.forEach((facet, index) => {
      expect(attributeNames(facet)).toEqual(["id", "fields", "seeMore", "placeholder"]);
      expect(stringProp(facet, "placeholder")).toBe(`Filter ${spec.facets[index].title}...`);
      expect(stringProp(facet, "id")).toBe(spec.facets[index].id);
      expect(stringArrayProp(facet, "fields")).toEqual([spec.facets[index].field]);
    });
  });

  it("gives the Antfly element its address and table exactly", () => {
    const { file } = parse(code);
    const [antfly] = elements(file, "Antfly");
    expect(attributeNames(antfly)).toEqual(["url", "table"]);
    expect(stringProp(antfly, "url")).toBe(spec.url);
    expect(stringProp(antfly, "table")).toBe(spec.table);
  });

  it("gives the search box and suggestions their fields exactly", () => {
    const { file } = parse(code);
    const [results] = elements(file, "Results");
    expect(stringArrayProp(results, "fields")).toEqual(spec.searchFields);
    const [autosuggest] = elements(file, "Autosuggest");
    expect(stringArrayProp(autosuggest, "fields")).toEqual(spec.autosuggest?.fields);
  });

  it("reads result fields by their exact names", () => {
    const { file } = parse(code);
    const lookups: string[] = [];
    const visit = (node: ts.Node) => {
      if (
        ts.isElementAccessExpression(node) &&
        node.expression.getText(file) === "_source" &&
        ts.isStringLiteral(node.argumentExpression)
      ) {
        lookups.push(node.argumentExpression.text);
      }
      if (
        ts.isArrayLiteralExpression(node) &&
        node.parent &&
        ts.isPropertyAccessExpression(node.parent)
      ) {
        lookups.push(...node.elements.filter(ts.isStringLiteral).map((element) => element.text));
      }
      ts.forEachChild(node, visit);
    };
    visit(file);
    expect(lookups).toEqual(
      expect.arrayContaining([
        spec.results?.thumbnailField,
        spec.results?.titleField,
        ...(spec.results?.fields ?? []),
      ])
    );
  });

  it("holds no closing script tag and no raw line or paragraph separator", () => {
    expect(code.toLowerCase()).not.toContain("</script");
    expect(code).not.toContain("\u2028");
    expect(code).not.toContain("\u2029");
  });
});
