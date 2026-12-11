#!/usr/bin/env node
// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

/**
 * The design-system check.
 *
 * It reads TSX with the TypeScript compiler and fails on markup that
 * hand-rolls what @antfly/design-system already has: a raw control, a field
 * built from a wrapper and a label, a color or a pixel size in a `style`
 * prop, a color written in a class name, and a `div` that is clicked.
 *
 * The rules, what each allows, and the component each message names all come
 * from `packages/design-system/primitives.json`. PRIMITIVES.md beside it is
 * written from the same file (`--write-table`), so the table people read and
 * the messages of the check cannot differ.
 *
 * Run it from a workspace that has a `design-system-lint.config.mjs`:
 *
 *   node scripts/lint-design-system.mjs [--config <file>] [--json] [file ...]
 *   node scripts/lint-design-system.mjs --write-table
 *
 * An exception is one comment, on the line or on the line above it:
 *
 *   // design-system: allow <rule> because <reason>
 */

import { existsSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

/** TypeScript from this workspace, or from the workspace the check is run in. */
function loadTypeScript() {
  for (const base of [
    import.meta.url,
    pathToFileURL(path.join(process.cwd(), "package.json")).href,
  ]) {
    try {
      return createRequire(base)("typescript");
    } catch {
      // Try the next place.
    }
  }
  throw new Error(
    "The design-system check needs the typescript package. Install it in this workspace."
  );
}

const ts = loadTypeScript();

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const packageDir = path.resolve(scriptDir, "../packages/design-system");
const primitivesPath = path.join(packageDir, "primitives.json");
const tablePath = path.join(packageDir, "PRIMITIVES.md");

export const primitives = JSON.parse(readFileSync(primitivesPath, "utf8"));

const CONFIG_NAME = "design-system-lint.config.mjs";
const SOURCE_FILE = /\.(tsx|ts|jsx|js|mjs)$/;
const TEST_FILE =
  /(\.(test|spec|stories)\.[cm]?[jt]sx?$)|(\.d\.ts$)|((^|\/)(test-support|__tests__)\/)/;

const rowsById = new Map(primitives.rows.map((row) => [row.id, row]));
const rulesById = new Map(primitives.rules.map((rule) => [rule.id, rule]));
const ruleIds = primitives.rules.map((rule) => rule.id);
const rawElements = rulesById.get("raw-element").elements;

// ---------------------------------------------------------------------------
// Messages, from the lookup table

function packageOf(row, component) {
  return primitives.packages[row.also?.[component] ?? row.from];
}

/** "Use FormField from @antfly/design-system/console, or Label from @antfly/design-system." */
function useSentence(rowIds) {
  const parts = rowIds.map((id) => {
    const row = rowsById.get(id);
    if (!row) throw new Error(`primitives.json: no row "${id}"`);
    const lead = row.components[0];
    return `${lead} from ${packageOf(row, lead)} (${lowerFirst(row.need)})`;
  });
  return `Use ${parts.join(", or ")}.`;
}

function lowerFirst(text) {
  return text.charAt(0).toLowerCase() + text.slice(1);
}

function adviceFor(ruleId) {
  const rule = rulesById.get(ruleId);
  const parts = [];
  if (rule.advice) parts.push(rule.advice.replaceAll("`", ""));
  if (rule.rows?.length) parts.push(useSentence(rule.rows));
  return parts.join(" ");
}

// ---------------------------------------------------------------------------
// Rules

const COLOR_KEYS = new Set([
  "color",
  "background",
  "backgroundColor",
  "backgroundImage",
  "border",
  "borderTop",
  "borderRight",
  "borderBottom",
  "borderLeft",
  "borderBlock",
  "borderInline",
  "outline",
  "outlineColor",
  "fill",
  "stroke",
  "caretColor",
  "accentColor",
  "textDecorationColor",
  "boxShadow",
]);
const COLOR_KEY_PATTERN = /^border\w*Color$/;

const SIZE_KEYS = new Set([
  "width",
  "height",
  "minWidth",
  "minHeight",
  "maxWidth",
  "maxHeight",
  "fontSize",
  "gap",
  "rowGap",
  "columnGap",
  "top",
  "right",
  "bottom",
  "left",
  "inset",
  "insetBlock",
  "insetInline",
  "borderWidth",
  "borderRadius",
  "flexBasis",
]);
const SIZE_KEY_PATTERN =
  /^(padding|margin|inset)(Top|Right|Bottom|Left|Block|Inline)?(Start|End)?$/;

const PALETTE =
  "slate|gray|zinc|neutral|stone|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo|violet|purple|fuchsia|pink|rose";
const COLOR_UTILITY =
  "bg|text|border(?:-[trblxyse])?|ring|ring-offset|outline|fill|stroke|from|via|to|divide|decoration|shadow|inset-shadow|accent|caret|placeholder";
const COLOR_PATTERNS = [
  {
    what: "hex color",
    pattern: /(?<![\w&/])#(?:[0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{3,4})(?![\w-])/g,
  },
  {
    what: "color function",
    pattern: /(?<![\w-])(?:rgba?|hsla?|oklch|oklab)\((?!\s*var\()/g,
  },
  {
    what: "palette utility",
    pattern: new RegExp(
      `(?<![\\w-])(?:${COLOR_UTILITY})-(?:(?:${PALETTE})-(?:50|[1-9]00|950)|white|black)(?![\\w-])`,
      "g"
    ),
  },
];

const FIELD_CONTROLS = new Set([
  "Input",
  "Textarea",
  "Select",
  "Slider",
  "MultiSelect",
  "RadioGroup",
  "ToggleGroup",
]);

function tagName(node) {
  return node.tagName.getText();
}

function attribute(opening, name) {
  return opening.attributes.properties.find(
    (property) => ts.isJsxAttribute(property) && property.name.getText() === name
  );
}

function propertyKey(property) {
  if (!property.name) return null;
  if (ts.isIdentifier(property.name)) return property.name.text;
  if (ts.isStringLiteralLike(property.name)) return property.name.text;
  return null;
}

/** True when the expression gives a fixed pixel size in every branch that is written out. */
function fixedPixels(expression) {
  if (ts.isParenthesizedExpression(expression)) return fixedPixels(expression.expression);
  if (ts.isNumericLiteral(expression)) return Number(expression.text) !== 0;
  if (ts.isPrefixUnaryExpression(expression) && ts.isNumericLiteral(expression.operand)) {
    return Number(expression.operand.text) !== 0;
  }
  if (ts.isStringLiteralLike(expression)) return /\d\s*px\b/.test(expression.text);
  if (ts.isConditionalExpression(expression)) {
    return fixedPixels(expression.whenTrue) || fixedPixels(expression.whenFalse);
  }
  return false;
}

function childElements(node) {
  const found = [];
  for (const child of node.children) {
    if (ts.isJsxElement(child)) found.push(child.openingElement);
    else if (ts.isJsxSelfClosingElement(child)) found.push(child);
  }
  return found;
}

/**
 * Names the control a child of a field draws: a control written out, one
 * chosen by a condition, or whatever a function the wrapper was given draws.
 */
function fieldControl(child) {
  if (ts.isJsxElement(child) || ts.isJsxSelfClosingElement(child)) {
    const name = tagName(ts.isJsxElement(child) ? child.openingElement : child);
    return FIELD_CONTROLS.has(name) ? name : null;
  }
  if (ts.isJsxExpression(child) && child.expression) return yieldedControl(child.expression);
  return null;
}

function yieldedControl(expression) {
  if (ts.isParenthesizedExpression(expression)) return yieldedControl(expression.expression);
  if (ts.isJsxElement(expression) || ts.isJsxSelfClosingElement(expression)) {
    return fieldControl(expression);
  }
  if (ts.isConditionalExpression(expression)) {
    return yieldedControl(expression.whenTrue) ?? yieldedControl(expression.whenFalse);
  }
  if (ts.isBinaryExpression(expression)) return yieldedControl(expression.right);
  if (ts.isCallExpression(expression) && ts.isIdentifier(expression.expression)) {
    return "the control a function draws";
  }
  return null;
}

function isImportPath(node) {
  const parent = node.parent;
  return (
    ts.isImportDeclaration(parent) ||
    ts.isExportDeclaration(parent) ||
    ts.isExternalModuleReference(parent) ||
    (ts.isCallExpression(parent) && parent.expression.kind === ts.SyntaxKind.ImportKeyword) ||
    (ts.isLiteralTypeNode(parent) && ts.isImportTypeNode(parent.parent))
  );
}

function collectViolations(sourceFile) {
  const found = [];
  const report = (rule, position, message) => {
    const { line, character } = sourceFile.getLineAndCharacterOfPosition(position);
    found.push({ rule, line: line + 1, column: character + 1, message });
  };

  const checkOpening = (opening, element) => {
    const name = tagName(opening);
    const start = opening.getStart(sourceFile);

    if (Object.hasOwn(rawElements, name)) {
      report("raw-element", start, `Raw <${name}>. ${useSentence(rawElements[name])}`);
    }

    if (
      (name === "div" || name === "span") &&
      attribute(opening, "onClick") &&
      !attribute(opening, "role")
    ) {
      report(
        "clickable-without-role",
        start,
        `<${name}> with onClick and no role. ${adviceFor("clickable-without-role")}`
      );
    }

    if (element) {
      const hasLabel = childElements(element).some((child) => tagName(child) === "Label");
      const control = hasLabel ? element.children.map(fieldControl).find(Boolean) : null;
      if (control) {
        report(
          "field-wrapper",
          start,
          `<${name}> holds a Label and ${control}. ${adviceFor("field-wrapper")}`
        );
      }
    }

    const style = attribute(opening, "style");
    const value = style?.initializer;
    if (value && ts.isJsxExpression(value) && value.expression) {
      let object = value.expression;
      while (ts.isParenthesizedExpression(object) || ts.isAsExpression(object)) {
        object = object.expression;
      }
      if (ts.isObjectLiteralExpression(object)) checkStyle(object);
    }
  };

  const checkStyle = (object) => {
    for (const property of object.properties) {
      if (!ts.isPropertyAssignment(property) && !ts.isShorthandPropertyAssignment(property)) {
        continue;
      }
      const key = propertyKey(property);
      if (!key || key.startsWith("--")) continue;
      const position = property.getStart(sourceFile);
      if (COLOR_KEYS.has(key) || COLOR_KEY_PATTERN.test(key)) {
        report("inline-style", position, `Inline style sets ${key}. ${adviceFor("inline-style")}`);
      } else if (
        (SIZE_KEYS.has(key) || SIZE_KEY_PATTERN.test(key)) &&
        ts.isPropertyAssignment(property) &&
        fixedPixels(property.initializer)
      ) {
        report(
          "inline-style",
          position,
          `Inline style gives ${key} a fixed pixel size. ${rulesById.get("inline-style").sizeAdvice.replaceAll("`", "")}`
        );
      }
    }
  };

  const checkText = (node) => {
    if (isImportPath(node)) return;
    const text = node.getText(sourceFile);
    const start = node.getStart(sourceFile);
    for (const { what, pattern } of COLOR_PATTERNS) {
      for (const match of text.matchAll(pattern)) {
        report(
          "color-literal",
          start + match.index,
          `${capitalize(what)} "${match[0]}". ${adviceFor("color-literal")}`
        );
      }
    }
  };

  const visit = (node) => {
    if (ts.isJsxElement(node)) checkOpening(node.openingElement, node);
    else if (ts.isJsxSelfClosingElement(node)) checkOpening(node, null);
    else if (
      ts.isStringLiteral(node) ||
      ts.isNoSubstitutionTemplateLiteral(node) ||
      ts.isTemplateHead(node) ||
      ts.isTemplateMiddle(node) ||
      ts.isTemplateTail(node)
    ) {
      checkText(node);
    }
    ts.forEachChild(node, visit);
  };
  visit(sourceFile);
  return found;
}

function capitalize(text) {
  return text.charAt(0).toUpperCase() + text.slice(1);
}

// ---------------------------------------------------------------------------
// Suppressions

const SUPPRESSION = /design-system:\s*allow\b\s*([\w-]*)\s*(.*)$/s;

/** Every comment of the file, read from the tokens' trivia and not from the text. */
function collectComments(sourceFile) {
  const text = sourceFile.text;
  const seen = new Set();
  const comments = [];
  const add = (ranges) => {
    for (const range of ranges ?? []) {
      if (seen.has(range.pos)) continue;
      seen.add(range.pos);
      comments.push(range);
    }
  };
  const visit = (node) => {
    if (node.kind === ts.SyntaxKind.JsxText) return;
    const children = node.getChildren(sourceFile);
    if (children.length === 0) {
      add(ts.getLeadingCommentRanges(text, node.pos));
      add(ts.getTrailingCommentRanges(text, node.end));
      return;
    }
    for (const child of children) visit(child);
  };
  visit(sourceFile);
  return comments;
}

function collectSuppressions(sourceFile) {
  const suppressions = [];
  const problems = [];
  for (const range of collectComments(sourceFile)) {
    let body = sourceFile.text.slice(range.pos, range.end);
    body = range.kind === ts.SyntaxKind.MultiLineCommentTrivia ? body.slice(2, -2) : body.slice(2);
    const match = SUPPRESSION.exec(body.trim());
    if (!match) continue;
    const start = sourceFile.getLineAndCharacterOfPosition(range.pos);
    const end = sourceFile.getLineAndCharacterOfPosition(range.end);
    const at = { line: start.line + 1, column: start.character + 1 };
    const rule = match[1];
    const reason = /^because\b\s*(.*)$/s.exec(match[2].trim())?.[1].trim() ?? "";
    if (!rulesById.has(rule)) {
      problems.push({
        ...at,
        rule: "suppression",
        message: `A suppression names one rule: ${ruleIds.join(", ")}. Write "design-system: allow <rule> because <reason>".`,
      });
      continue;
    }
    if (!/\p{L}{2,}/u.test(reason)) {
      problems.push({
        ...at,
        rule: "suppression",
        message: `A suppression of ${rule} gives its reason in words: "design-system: allow ${rule} because <reason>".`,
      });
      continue;
    }
    suppressions.push({ ...at, rule, reason, endLine: end.line + 1, used: false });
  }
  return { suppressions, problems };
}

// ---------------------------------------------------------------------------
// One file

/** Checks one file's text. Returns its violations and the suppressions in force. */
export function checkSource(fileName, text) {
  const kind = /\.[jt]sx$/.test(fileName)
    ? ts.ScriptKind.TSX
    : /\.ts$/.test(fileName)
      ? ts.ScriptKind.TS
      : ts.ScriptKind.JS;
  const sourceFile = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true, kind);
  const { suppressions, problems } = collectSuppressions(sourceFile);
  const violations = [];
  for (const violation of collectViolations(sourceFile)) {
    const suppression = suppressions.find(
      (candidate) =>
        candidate.rule === violation.rule &&
        (candidate.line === violation.line || candidate.endLine + 1 === violation.line)
    );
    if (suppression) suppression.used = true;
    else violations.push(violation);
  }
  for (const suppression of suppressions) {
    if (suppression.used) continue;
    problems.push({
      line: suppression.line,
      column: suppression.column,
      rule: "suppression",
      message: `This suppression of ${suppression.rule} matches nothing on its line or the next. Remove it.`,
    });
  }
  violations.push(...problems);
  violations.sort((a, b) => a.line - b.line || a.column - b.column);
  return {
    violations,
    suppressions: suppressions
      .filter((suppression) => suppression.used)
      .map(({ line, rule, reason }) => ({ line, rule, reason })),
  };
}

// ---------------------------------------------------------------------------
// The lookup table as Markdown

function code(name) {
  return `\`${name}\``;
}

export function renderTable() {
  const lines = [
    "# Primitives: what to build a console page from",
    "",
    "<!-- Written from primitives.json by `node scripts/lint-design-system.mjs --write-table`, run from `ts/`. Change primitives.json, not this file. -->",
    "",
    "Find what the page needs in the first column and use the component beside it. A raw",
    "element or a hand-built control in its place fails the design-system check, and the",
    "check's message names the same component. The rules for how a page is laid out are in",
    "[`DESIGN.md`](DESIGN.md).",
    "",
    "| Need | Component | Import from | How | When not to use it |",
    "|------|-----------|-------------|-----|--------------------|",
  ];
  for (const row of primitives.rows) {
    const packages = [...new Set(row.components.map((component) => packageOf(row, component)))];
    const from =
      packages.length === 1
        ? code(packages[0])
        : row.components
            .map((component) => `${code(component)}: ${code(packageOf(row, component))}`)
            .join("; ");
    lines.push(
      `| ${row.need} | ${row.components.map(code).join(", ")} | ${from} | ${row.use} | ${row.avoid} |`
    );
  }
  lines.push(
    "",
    "## No primitive yet",
    "",
    "These needs have no component. Build the component in the design system before a page",
    "needs it a second time.",
    "",
    "| Need | Until there is one |",
    "|------|--------------------|"
  );
  for (const row of primitives.noPrimitive) lines.push(`| ${row.need} | ${row.meanwhile} |`);
  lines.push(
    "",
    "## What the check fails",
    "",
    "The check reads JSX in the paths a workspace gives it. `README.md` says how to run it.",
    "",
    "| Rule | Fails | Allows | Use instead |",
    "|------|-------|--------|-------------|"
  );
  for (const rule of primitives.rules) {
    const rows = rule.elements ? [...new Set(Object.values(rule.elements).flat())] : rule.rows;
    const instead = [
      rule.advice,
      rule.sizeAdvice,
      rows.length
        ? rows
            .map((id) => code(rowsById.get(id).components[0]))
            .filter(unique)
            .join(", ")
        : null,
    ]
      .filter(Boolean)
      .join(" ");
    lines.push(`| ${code(rule.id)} | ${rule.fails} | ${rule.allows} | ${instead} |`);
  }
  lines.push(
    "",
    "An exception is a comment on the line, or on the line above it, that names the rule and",
    "gives the reason in words:",
    "",
    "```tsx",
    "{/* design-system: allow raw-element because the browser's own file input is styled by its label */}",
    '<input type="file" />',
    "```",
    "",
    "A comment with no reason fails, and so does one that matches nothing.",
    ""
  );
  return lines.join("\n");
}

function unique(value, index, all) {
  return all.indexOf(value) === index;
}

// ---------------------------------------------------------------------------
// Files and configuration

function walk(target, files) {
  const stat = statSync(target);
  if (stat.isFile()) {
    files.push(target);
    return;
  }
  for (const entry of readdirSync(target, { withFileTypes: true })) {
    if (entry.name === "node_modules" || entry.name === "dist" || entry.name.startsWith(".")) {
      continue;
    }
    const full = path.join(target, entry.name);
    if (entry.isDirectory()) walk(full, files);
    else if (entry.isFile()) files.push(full);
  }
}

function under(file, roots) {
  return roots.some((root) => file === root || file.startsWith(`${root}${path.sep}`));
}

/**
 * The files a configuration checks.
 *
 * `include` and `exclude` are files or directories, relative to the
 * configuration. `legacy` lists files that are left out until they are
 * rebuilt. Tests, stories and type declarations are never checked.
 */
export function resolveFiles(config, baseDir) {
  const absolute = (entry) => path.resolve(baseDir, entry);
  const exclude = (config.exclude ?? []).map(absolute);
  const legacy = (config.legacy ?? []).map(absolute);
  const missing = [...(config.include ?? []), ...(config.exclude ?? []), ...(config.legacy ?? [])]
    .filter((entry) => !existsSync(absolute(entry)))
    .sort();
  const files = [];
  for (const entry of config.include ?? []) {
    if (existsSync(absolute(entry))) walk(absolute(entry), files);
  }
  const relative = (file) => path.relative(baseDir, file).split(path.sep).join("/");
  const checked = [];
  const skipped = [];
  for (const file of [...new Set(files)].sort()) {
    const name = relative(file);
    if (!SOURCE_FILE.test(name) || TEST_FILE.test(name) || under(file, exclude)) continue;
    if (under(file, legacy)) skipped.push(name);
    else checked.push(name);
  }
  return { checked, skipped, missing };
}

async function loadConfig(configPath) {
  if (!existsSync(configPath)) {
    throw new Error(
      `No ${CONFIG_NAME} at ${configPath}. Give the paths to check as arguments, or add the file.`
    );
  }
  const module = await import(pathToFileURL(configPath).href);
  return module.default;
}

// ---------------------------------------------------------------------------
// Command line

async function main(argv) {
  const args = [...argv];
  const flags = new Set();
  const paths = [];
  let configPath = null;
  while (args.length) {
    const arg = args.shift();
    if (arg === "--config") configPath = path.resolve(args.shift() ?? "");
    else if (arg.startsWith("--")) flags.add(arg);
    else paths.push(arg);
  }

  if (flags.has("--write-table")) {
    writeFileSync(tablePath, renderTable());
    console.log(`Wrote ${path.relative(process.cwd(), tablePath)}`);
    return 0;
  }
  if (flags.has("--table")) {
    process.stdout.write(renderTable());
    return 0;
  }

  const baseDir = configPath ? path.dirname(configPath) : process.cwd();
  const config =
    paths.length > 0 && !configPath
      ? { include: paths }
      : await loadConfig(configPath ?? path.join(baseDir, CONFIG_NAME));
  if (paths.length > 0 && configPath) config.include = paths;

  const { checked, skipped, missing } = resolveFiles(config, baseDir);
  const results = [];
  let suppressed = 0;
  let failed = 0;
  for (const file of checked) {
    const result = checkSource(file, readFileSync(path.join(baseDir, file), "utf8"));
    suppressed += result.suppressions.length;
    failed += result.violations.length;
    results.push({ file, ...result });
  }

  let tableStale = false;
  if (config.table) {
    const target = path.resolve(baseDir, config.table);
    tableStale = !existsSync(target) || readFileSync(target, "utf8") !== renderTable();
  }

  if (flags.has("--json")) {
    console.log(JSON.stringify({ files: results, skipped, missing, tableStale }, null, 2));
    return failed > 0 || missing.length > 0 || tableStale ? 1 : 0;
  }

  if (skipped.length > 0) {
    console.log(`design-system check: ${skipped.length} files left out until they are rebuilt:`);
    for (const file of skipped) console.log(`  ${file}`);
  }
  for (const entry of missing) {
    console.error(`design-system check: ${entry} is in the configuration and does not exist.`);
  }
  if (tableStale) {
    console.error(
      `design-system check: ${config.table} does not match primitives.json. Run "node scripts/lint-design-system.mjs --write-table" from ts/.`
    );
  }
  for (const { file, violations } of results) {
    for (const violation of violations) {
      console.error(
        `${file}:${violation.line}:${violation.column} ${violation.rule} ${violation.message}`
      );
    }
  }
  if (flags.has("--suppressions")) {
    for (const { file, suppressions } of results) {
      for (const suppression of suppressions) {
        console.log(
          `${file}:${suppression.line} ${suppression.rule} because ${suppression.reason}`
        );
      }
    }
  }
  const summary = `design-system check: ${checked.length} files, ${failed} violations, ${suppressed} suppressed with a reason.`;
  if (failed > 0 || missing.length > 0 || tableStale) {
    console.error(summary);
    console.error("The table of needs and components is packages/design-system/PRIMITIVES.md.");
    return 1;
  }
  console.log(summary);
  return 0;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).then(
    (status) => {
      process.exitCode = status;
    },
    (error) => {
      console.error(`design-system check: ${error.message}`);
      process.exitCode = 2;
    }
  );
}
