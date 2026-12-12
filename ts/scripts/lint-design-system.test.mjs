// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

/**
 * Tests of the design-system check. Each rule has four fixtures: one that
 * fails, one that passes, one suppressed with a reason, and one whose
 * suppression is bare and fails. Some rules have more, named for what they
 * read. Run with `node --test` from `ts/`.
 */

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { checkSource, primitives, renderTable, resolveFiles } from "./lint-design-system.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const fixtures = path.join(here, "lint-design-system-fixtures");
const packageDir = path.resolve(here, "../packages/design-system");

function check(name) {
  const file = path.join(fixtures, name);
  return checkSource(file, readFileSync(file, "utf8"));
}

function rulesOf(result) {
  return result.violations.map((violation) => violation.rule);
}

const expectedFailures = {
  "raw-element": 3,
  "field-wrapper": 1,
  "control-name": 6,
  "inline-style": 3,
  "color-literal": 5,
  "clickable-without-role": 1,
};

/**
 * Fixtures beyond the four of each rule, one for each way a rule reads the
 * code: `<rule>.<what>.fail.*` fails that rule the given number of times and
 * no other, and `<rule>.<what>.pass.*` passes.
 */
const moreFailures = {
  "raw-element.indirect.fail.tsx": 6,
  "raw-element.module.fail.mts": 1,
  "raw-element.module.fail.cts": 1,
  "field-wrapper.alias.fail.tsx": 3,
  "color-literal.context.fail.tsx": 5,
  "color-literal.named.fail.tsx": 7,
};
const morePasses = [
  "raw-element.indirect.pass.tsx",
  "field-wrapper.alias.pass.tsx",
  "control-name.computed.pass.tsx",
  "color-literal.prose.pass.tsx",
  "color-literal.named.pass.tsx",
];

for (const rule of primitives.rules.map((entry) => entry.id)) {
  describe(rule, () => {
    it("fails its failing fixture", () => {
      const result = check(`${rule}.fail.tsx`);
      assert.deepEqual(
        rulesOf(result),
        Array(expectedFailures[rule]).fill(rule),
        JSON.stringify(result.violations, null, 2)
      );
    });

    it("passes its passing fixture", () => {
      assert.deepEqual(check(`${rule}.pass.tsx`).violations, []);
    });

    it("passes a suppression that names the rule and gives a reason", () => {
      const result = check(`${rule}.suppressed.tsx`);
      assert.deepEqual(result.violations, []);
      assert.equal(result.suppressions.length, 1);
      assert.equal(result.suppressions[0].rule, rule);
      assert.match(result.suppressions[0].reason, /\p{L}{2,}/u);
    });

    it("fails a bare suppression, and the violation under it", () => {
      const result = check(`${rule}.bare.tsx`);
      assert.ok(rulesOf(result).includes("suppression"), JSON.stringify(result.violations));
      assert.ok(rulesOf(result).includes(rule), JSON.stringify(result.violations));
    });
  });
}

describe("more fixtures", () => {
  for (const [name, count] of Object.entries(moreFailures)) {
    it(`${name} fails ${count} times`, () => {
      const rule = name.split(".")[0];
      const result = check(name);
      assert.deepEqual(
        rulesOf(result),
        Array(count).fill(rule),
        JSON.stringify(result.violations, null, 2)
      );
    });
  }
  for (const name of morePasses) {
    it(`${name} passes`, () => {
      assert.deepEqual(check(name).violations, []);
    });
  }
});

describe("what each detection reads", () => {
  const violations = (text, rule) =>
    checkSource("page.tsx", text).violations.filter((violation) => violation.rule === rule);

  it("reads createElement from React, and not from the document", () => {
    assert.equal(violations('React.createElement("button");', "raw-element").length, 1);
    assert.equal(violations('createElement("select");', "raw-element").length, 1);
    assert.equal(violations('document.createElement("button");', "raw-element").length, 0);
  });

  it("reads a tag held in a name and a tag given to as", () => {
    assert.equal(violations('const T = "pre"; const a = <T />;', "raw-element").length, 1);
    assert.equal(violations('const a = <Text as="label" />;', "raw-element").length, 1);
    assert.equal(violations('const T = "section"; const a = <T />;', "raw-element").length, 0);
    const scoped = violations(
      'function A() { const T = "a"; return <T />; }\nfunction B() { const T = "button"; return <T />; }',
      "raw-element"
    );
    assert.deepEqual(
      scoped.map((violation) => violation.line),
      [2]
    );
  });

  it("reads a hex as a color only where the text shows it is one", () => {
    const hex = (text) => violations(text, "color-literal").length;
    assert.equal(hex('const a = "#fff";'), 1);
    assert.equal(hex('const a = "border: 1px solid #000";'), 1);
    assert.equal(hex('const a = "--accent: #123456";'), 1);
    assert.equal(hex('const a = "shadow-[0_0_0_1px_#000]";'), 1);
    assert.equal(hex('const a = "color-mix(in oklch, #fff 50%, transparent)";'), 1);
    assert.equal(hex('const a = "see #123";'), 0);
    assert.equal(hex('const a = "fixes #abc in a sentence";'), 0);
    assert.equal(hex('const a = "the #fed rule";'), 0);
    assert.equal(hex('const a = "Note: see #123";'), 0);
  });

  it("names the label beside a control that names nothing", () => {
    const [found] = violations(
      "const a = <Field><FieldLabel>Model</FieldLabel><Select><SelectTrigger /></Select></Field>;",
      "control-name"
    );
    assert.match(found.message, /The FieldLabel beside it has no htmlFor/);
  });

  it("reads a control passed to a function as undecided", () => {
    assert.equal(violations("const a = <div>{wrap(<Input />)}</div>;", "control-name").length, 0);
    assert.equal(
      violations(
        "const a = <div>{items.map((item) => <Input key={item} />)}</div>;",
        "control-name"
      ).length,
      1
    );
  });
});

describe("messages", () => {
  const message = (text, rule) =>
    checkSource("page.tsx", text).violations.find((violation) => violation.rule === rule)
      ?.message ?? "";

  it("name the component to use and where it is imported from", () => {
    assert.match(
      message("const a = <pre>x</pre>;", "raw-element"),
      /Use CodeValue from @antfly\/design-system\/console/
    );
    assert.match(
      message("const a = <button>x</button>;", "raw-element"),
      /Use Button from @antfly\/design-system \(a button\)/
    );
    assert.match(
      message("const a = <details>x</details>;", "raw-element"),
      /Use Collapsible from @antfly\/design-system/
    );
    assert.match(
      message(
        'const a = <div><Label htmlFor="a">A</Label><Input id="a" /></div>;',
        "field-wrapper"
      ),
      /Use FormField from @antfly\/design-system\/console/
    );
    assert.match(
      message("const a = <div onClick={go}>x</div>;", "clickable-without-role"),
      /Use Button from @antfly\/design-system/
    );
  });

  it("come from the lookup table, so every row they name exists", () => {
    const rows = new Set(primitives.rows.map((row) => row.id));
    for (const rule of primitives.rules) {
      const named = rule.elements ? Object.values(rule.elements).flat() : rule.rows;
      for (const id of named) assert.ok(rows.has(id), `${rule.id} names no row "${id}"`);
    }
  });
});

describe("suppressions", () => {
  it("fail when they match nothing on their line or the next", () => {
    const result = checkSource(
      "page.tsx",
      "// design-system: allow raw-element because nothing is here\nconst a = 1;\n"
    );
    assert.deepEqual(rulesOf(result), ["suppression"]);
  });

  it("fail when they name a rule that does not exist", () => {
    const result = checkSource(
      "page.tsx",
      "// design-system: allow raw-button because it is old\nconst a = <button />;\n"
    );
    assert.deepEqual(rulesOf(result).sort(), ["raw-element", "suppression"]);
  });

  it("cover only the rule they name", () => {
    const result = checkSource(
      "page.tsx",
      "// design-system: allow inline-style because it is drawn\nconst a = <button />;\n"
    );
    assert.deepEqual(rulesOf(result).sort(), ["raw-element", "suppression"]);
  });
});

describe("files", () => {
  it("skip tests and stories, and list legacy files apart", () => {
    const { checked, skipped, missing } = resolveFiles(
      {
        include: ["."],
        legacy: ["raw-element.fail.tsx"],
        exclude: ["color-literal.fail.tsx"],
      },
      fixtures
    );
    assert.deepEqual(skipped, ["raw-element.fail.tsx"]);
    assert.ok(!checked.includes("raw-element.fail.tsx"));
    assert.ok(!checked.includes("color-literal.fail.tsx"));
    assert.ok(checked.includes("raw-element.pass.tsx"));
    assert.ok(checked.includes("raw-element.module.fail.mts"));
    assert.ok(checked.includes("raw-element.module.fail.cts"));
    assert.deepEqual(missing, []);
  });

  it("report a configured path that does not exist", () => {
    const { missing } = resolveFiles({ include: ["gone"] }, fixtures);
    assert.deepEqual(missing, ["gone"]);
  });
});

describe("the lookup table", () => {
  it("matches PRIMITIVES.md", () => {
    assert.equal(readFileSync(path.join(packageDir, "PRIMITIVES.md"), "utf8"), renderTable());
  });

  it("names only components the package exports from the path it gives", () => {
    const ts = createRequire(import.meta.url)("typescript");
    const entries = {
      [primitives.packages.root]: path.join(packageDir, "src/index.ts"),
      [primitives.packages.console]: path.join(packageDir, "src/console/index.ts"),
    };
    const program = ts.createProgram(Object.values(entries), {
      jsx: ts.JsxEmit.ReactJSX,
      module: ts.ModuleKind.ESNext,
      moduleResolution: ts.ModuleResolutionKind.Bundler,
      target: ts.ScriptTarget.ES2022,
      baseUrl: packageDir,
      paths: { "@/*": ["src/*"] },
      noEmit: true,
      skipLibCheck: true,
    });
    const checker = program.getTypeChecker();
    const exported = {};
    for (const [name, file] of Object.entries(entries)) {
      const symbol = checker.getSymbolAtLocation(program.getSourceFile(file));
      exported[name] = new Set(checker.getExportsOfModule(symbol).map((entry) => entry.name));
    }
    const missing = [];
    for (const row of primitives.rows) {
      for (const component of row.components) {
        const from = primitives.packages[row.also?.[component] ?? row.from];
        if (!exported[from].has(component)) missing.push(`${component} from ${from}`);
      }
    }
    assert.deepEqual(missing, []);
  });
});
