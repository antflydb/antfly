import ts from "typescript";
import { describe, expect, it } from "vitest";
import {
  jsStringArray,
  jsStringLiteral,
  jsxStringArrayProp,
  jsxStringProp,
  shellQuote,
} from "./code-literals";

const HOSTILE = [
  "",
  "plain",
  'a "quoted" word',
  'back\\slash \\" and \\n',
  "{braces} and <b>tags</b> and & amp",
  // biome-ignore lint/suspicious/noTemplateCurlyInString: the text a template would read is the point.
  "tick ` and ${window.x}",
  "new\nline and\rreturn and\ttab",
  "</script><script>alert(1)</script>",
  "<!-- comment --> and ]]>",
  "line\u2028separator\u2029paragraph",
  "emoji \u{1F41C} and nul \u0000",
];

/** The value of the one expression a TypeScript source holds, read by the parser. */
function parsedString(source: string): string {
  const file = ts.createSourceFile("x.ts", `(${source});`, ts.ScriptTarget.Latest, true);
  expect((file as unknown as { parseDiagnostics: ts.Diagnostic[] }).parseDiagnostics).toEqual([]);
  const statement = file.statements[0] as ts.ExpressionStatement;
  const literal = (statement.expression as ts.ParenthesizedExpression).expression;
  expect(ts.isStringLiteral(literal)).toBe(true);
  return (literal as ts.StringLiteral).text;
}

/** The prop a JSX element written with one prop holds, read by the parser. */
function parsedProp(prop: string): ts.JsxAttribute {
  const file = ts.createSourceFile(
    "x.tsx",
    `const x = <C ${prop} />;`,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX
  );
  expect((file as unknown as { parseDiagnostics: ts.Diagnostic[] }).parseDiagnostics).toEqual([]);
  let found: ts.JsxAttribute | undefined;
  const visit = (node: ts.Node) => {
    if (ts.isJsxSelfClosingElement(node)) {
      expect(node.attributes.properties).toHaveLength(1);
      found = node.attributes.properties[0] as ts.JsxAttribute;
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  if (!found) throw new Error("no element");
  return found;
}

describe("jsStringLiteral", () => {
  it.each(HOSTILE)("reads back as the same string: %j", (value) => {
    expect(parsedString(jsStringLiteral(value))).toBe(value);
    expect(JSON.parse(jsStringLiteral(value))).toBe(value);
  });

  it("writes no angle bracket and no raw line or paragraph separator", () => {
    for (const value of HOSTILE) {
      const literal = jsStringLiteral(value);
      expect(literal).not.toMatch(/[<>\u2028\u2029]/);
    }
    expect(jsStringLiteral("</script>")).toBe('"\\u003c/script\\u003e"');
  });

  it("leaves a plain string as JSON writes it", () => {
    expect(jsStringLiteral("title")).toBe('"title"');
  });
});

describe("jsStringArray", () => {
  it("writes an array of literals", () => {
    expect(jsStringArray(["a", 'b"'])).toBe('["a", "b\\""]');
    expect(jsStringArray([])).toBe("[]");
  });
});

describe("jsxStringProp", () => {
  it.each(HOSTILE)("holds the same string as an expression: %j", (value) => {
    const prop = parsedProp(jsxStringProp("title", value));
    expect(prop.name.getText()).toBe("title");
    const initializer = prop.initializer;
    if (!initializer || !ts.isJsxExpression(initializer) || !initializer.expression) {
      throw new Error("not an expression");
    }
    expect(ts.isStringLiteral(initializer.expression)).toBe(true);
    expect((initializer.expression as ts.StringLiteral).text).toBe(value);
  });
});

describe("jsxStringArrayProp", () => {
  it("holds the same strings as an array expression", () => {
    const prop = parsedProp(jsxStringArrayProp("fields", HOSTILE));
    const initializer = prop.initializer;
    if (!initializer || !ts.isJsxExpression(initializer) || !initializer.expression) {
      throw new Error("not an expression");
    }
    const array = initializer.expression;
    if (!ts.isArrayLiteralExpression(array)) throw new Error("not an array");
    expect(array.elements.map((element) => (element as ts.StringLiteral).text)).toEqual(HOSTILE);
  });
});

describe("shellQuote", () => {
  it("leaves a plain name bare", () => {
    expect(shellQuote("acme/embed")).toBe("acme/embed");
    expect(shellQuote("acme/embed:f16")).toBe("acme/embed:f16");
    expect(shellQuote("user@host:8080/a_b.c+d=e,f%g")).toBe("user@host:8080/a_b.c+d=e,f%g");
  });

  it("quotes an empty string", () => {
    expect(shellQuote("")).toBe("''");
  });

  it("quotes a value that starts with a dash", () => {
    expect(shellQuote("-rf")).toBe("'-rf'");
    expect(shellQuote("--help")).toBe("'--help'");
  });

  it("quotes what a shell reads as more than one plain word", () => {
    expect(shellQuote("a b")).toBe("'a b'");
    expect(shellQuote("x; rm -rf ~")).toBe("'x; rm -rf ~'");
    expect(shellQuote("$(id)")).toBe("'$(id)'");
    expect(shellQuote("`id`")).toBe("'`id`'");
    expect(shellQuote("a\nb")).toBe("'a\nb'");
    expect(shellQuote("~")).toBe("'~'");
    expect(shellQuote("*")).toBe("'*'");
  });

  it("writes a single quote as a closed, escaped and reopened quote", () => {
    expect(shellQuote("it's")).toBe("'it'\\''s'");
    expect(shellQuote("'")).toBe("''\\'''");
  });
});
