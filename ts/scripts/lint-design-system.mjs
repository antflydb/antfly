#!/usr/bin/env node
// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

/**
 * The design-system check.
 *
 * It reads TSX with the TypeScript compiler and fails on markup that
 * hand-rolls what @antfly/design-system already has: a raw control, a field
 * built from a wrapper and a label, a control the file shows has no
 * accessible name, a color or a pixel size in a `style` prop, a color written
 * in the code, and a `div` that is clicked.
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
const SOURCE_FILE = /\.(tsx|[cm]?ts|jsx|[cm]?js)$/;
const TEST_FILE =
  /(\.(test|spec|stories)\.[cm]?[jt]sx?$)|(\.d\.[cm]?ts$)|((^|\/)(test-support|__tests__)\/)/;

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

/** Colors that are not hex: they are a color wherever they are written. */
const COLOR_PATTERNS = [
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

const HEX =
  /(?<![0-9A-Za-z&/#])#(?:[0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{3,4})(?![0-9A-Za-z-])/g;
const HEX_WHOLE = /^#(?:[0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{3,4})$/;

/** The CSS properties a hex color is a value of in CSS written as text. */
const CSS_COLOR_PROPERTY =
  /(?:^|[\s;{"'`])(--[\w-]+|color|background(?:-color|-image)?|border(?:-(?:top|right|bottom|left|block|inline)(?:-start|-end)?)?(?:-color)?|outline(?:-color)?|fill|stroke|(?:box|text)-shadow|caret-color|accent-color|column-rule(?:-color)?|text-decoration(?:-color)?|stop-color|flood-color|lighting-color|scrollbar-color)\s*:\s*[^;{}]*$/i;

/** CSS functions whose arguments are colors. */
const CSS_COLOR_FUNCTION =
  /(?:(?:repeating-)?(?:linear|radial|conic)-gradient|color-mix|drop-shadow|light-dark)\(/gi;

/** Words that may stand beside a color in a CSS value, as in `1px solid #000`. */
const CSS_VALUE_WORDS = new Set([
  "solid",
  "dashed",
  "dotted",
  "double",
  "groove",
  "ridge",
  "inset",
  "outset",
  "none",
  "transparent",
  "currentcolor",
  "inherit",
  "initial",
  "!important",
]);
const CSS_NUMBER = /^-?(?:\d+\.?\d*|\.\d+)(?:px|rem|em|%|deg|vh|vw|vmin|vmax|ch|ex|pt|s|ms)?$/;

/** The CSS named colors. `transparent` and `currentColor` are not among them. */
const NAMED_COLORS = new Set(
  (
    "aliceblue antiquewhite aqua aquamarine azure beige bisque black blanchedalmond blue " +
    "blueviolet brown burlywood cadetblue chartreuse chocolate coral cornflowerblue cornsilk " +
    "crimson cyan darkblue darkcyan darkgoldenrod darkgray darkgreen darkgrey darkkhaki " +
    "darkmagenta darkolivegreen darkorange darkorchid darkred darksalmon darkseagreen " +
    "darkslateblue darkslategray darkslategrey darkturquoise darkviolet deeppink deepskyblue " +
    "dimgray dimgrey dodgerblue firebrick floralwhite forestgreen fuchsia gainsboro ghostwhite " +
    "gold goldenrod gray green greenyellow grey honeydew hotpink indianred indigo ivory khaki " +
    "lavender lavenderblush lawngreen lemonchiffon lightblue lightcoral lightcyan " +
    "lightgoldenrodyellow lightgray lightgreen lightgrey lightpink lightsalmon lightseagreen " +
    "lightskyblue lightslategray lightslategrey lightsteelblue lightyellow lime limegreen linen " +
    "magenta maroon mediumaquamarine mediumblue mediumorchid mediumpurple mediumseagreen " +
    "mediumslateblue mediumspringgreen mediumturquoise mediumvioletred midnightblue mintcream " +
    "mistyrose moccasin navajowhite navy oldlace olive olivedrab orange orangered orchid " +
    "palegoldenrod palegreen paleturquoise palevioletred papayawhip peachpuff peru pink plum " +
    "powderblue purple rebeccapurple red rosybrown royalblue saddlebrown salmon sandybrown " +
    "seagreen seashell sienna silver skyblue slateblue slategray slategrey snow springgreen " +
    "steelblue tan teal thistle tomato turquoise violet wheat white whitesmoke yellow yellowgreen"
  ).split(" ")
);

/** Attributes that take a color, on SVG drawing elements above all. */
const COLOR_ATTRIBUTES = new Set([
  "fill",
  "stroke",
  "color",
  "stopColor",
  "floodColor",
  "lightingColor",
  "stop-color",
  "flood-color",
  "lighting-color",
]);

/**
 * A class with a Tailwind arbitrary value or property: `bg-[red]`,
 * `shadow-[0_0_0_1px_#000]`, `[color:red]`. The bracket of a variant
 * (`data-[state=open]:`) is followed by a colon and is not a value.
 */
const ARBITRARY = /(?<![\w\]])(?:[\w-]*-)?\[([^\]\s]+)\](?!:)/g;

/** Controls the field-wrapper rule looks for beside a label. */
const FIELD_CONTROLS = new Set([
  "Input",
  "Textarea",
  "Select",
  "Slider",
  "MultiSelect",
  "RadioGroup",
  "ToggleGroup",
]);

/** Labels, for both the field-wrapper rule and the control-name rule. */
const LABELS = new Set(["Label", "FieldLabel"]);

/** Controls of the design system that need an accessible name of their own. */
const NAMED_CONTROLS = new Set([
  "Input",
  "Textarea",
  "SelectTrigger",
  "Checkbox",
  "Switch",
  "Slider",
  "RadioGroup",
  "MultiSelectTrigger",
  "InputGroupInput",
  "InputGroupTextarea",
]);

/** Elements that hold text inside a label, and no control. */
const TEXT_ELEMENTS = new Set([
  "span",
  "strong",
  "em",
  "b",
  "i",
  "code",
  "small",
  "abbr",
  "kbd",
  "sup",
  "sub",
  "br",
]);

/** Components that give the control inside them its name or its id. */
const NAMING_WRAPPERS = new Set(["FormControl"]);

const DESIGN_SYSTEM_MODULE = /^@antfly\/design-system(\/|$)|(^|\/)components\/ui\//;

function attribute(opening, name) {
  return opening.attributes.properties.find(
    (property) => ts.isJsxAttribute(property) && property.name.getText() === name
  );
}

function hasSpread(opening) {
  return opening.attributes.properties.some((property) => ts.isJsxSpreadAttribute(property));
}

function propertyKey(property) {
  if (!property.name) return null;
  if (ts.isIdentifier(property.name)) return property.name.text;
  if (ts.isStringLiteralLike(property.name)) return property.name.text;
  return null;
}

function unwrap(expression) {
  let node = expression;
  while (
    node &&
    (ts.isParenthesizedExpression(node) ||
      ts.isAsExpression(node) ||
      ts.isSatisfiesExpression?.(node) ||
      ts.isNonNullExpression(node))
  ) {
    node = node.expression;
  }
  return node;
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

function isFunctionLike(node) {
  return (
    ts.isArrowFunction(node) ||
    ts.isFunctionExpression(node) ||
    ts.isFunctionDeclaration(node) ||
    ts.isMethodDeclaration(node)
  );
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

function capitalize(text) {
  return text.charAt(0).toUpperCase() + text.slice(1);
}

// ---------------------------------------------------------------------------
// What a file binds: imports, names declared in it, and names that hold a tag

/**
 * Reads the names a file binds that the rules need:
 *
 * - `designSystem`: local name to exported name, for names imported from the
 *   design system (`import { Label as L }`), and the names of its namespace
 *   imports (`import * as DS`);
 * - `elsewhere`: names imported from any other module or declared in the file,
 *   which are not the design system's component of that name;
 * - `react`: the names `React.createElement` and `createElement` go by;
 * - `textOf`: the texts a name is bound to where it is used, for names bound
 *   to text or to one of several texts, such as `const Tag = "button"` and
 *   `{ as: Tag = "button" }`;
 * - `htmlFor`: every `htmlFor` written as fixed text, and whether one is not.
 */
function collectBindings(sourceFile) {
  const designSystem = new Map();
  const designSystemNamespaces = new Set();
  const elsewhere = new Set();
  const reactNamespaces = new Set(["React"]);
  const reactCreateElement = new Set(["createElement"]);
  const strings = new Map();
  const htmlFor = new Set();
  let dynamicHtmlFor = false;

  for (const statement of sourceFile.statements) {
    if (!ts.isImportDeclaration(statement) || !ts.isStringLiteral(statement.moduleSpecifier)) {
      continue;
    }
    const from = statement.moduleSpecifier.text;
    const fromDesignSystem = DESIGN_SYSTEM_MODULE.test(from);
    const fromReact = from === "react";
    const clause = statement.importClause;
    if (!clause) continue;
    if (clause.name) {
      if (fromReact) reactNamespaces.add(clause.name.text);
      else elsewhere.add(clause.name.text);
    }
    const bindings = clause.namedBindings;
    if (bindings && ts.isNamespaceImport(bindings)) {
      if (fromDesignSystem) designSystemNamespaces.add(bindings.name.text);
      else if (fromReact) reactNamespaces.add(bindings.name.text);
      else elsewhere.add(bindings.name.text);
    } else if (bindings && ts.isNamedImports(bindings)) {
      for (const element of bindings.elements) {
        const local = element.name.text;
        const imported = element.propertyName?.text ?? local;
        if (fromDesignSystem) designSystem.set(local, imported);
        else if (fromReact && imported === "createElement") reactCreateElement.add(local);
        else elsewhere.add(local);
      }
    }
  }

  // Each name bound to text is kept with the function (or the file) it is
  // declared in, and a use of the name reads the nearest of them.
  const addStrings = (name, initializer, declaration) => {
    const values = stringValues(initializer);
    if (values.length === 0) return;
    let scope = declaration.parent;
    while (scope && !isFunctionLike(scope) && !ts.isSourceFile(scope)) scope = scope.parent;
    strings.set(name, [...(strings.get(name) ?? []), { scope, values }]);
  };
  const textOf = (identifier) => {
    const entries = strings.get(identifier.text);
    if (!entries) return undefined;
    for (let scope = identifier.parent; scope; scope = scope.parent) {
      const entry = entries.find((candidate) => candidate.scope === scope);
      if (entry) return entry.values;
    }
    return undefined;
  };

  const visit = (node) => {
    if (
      (ts.isFunctionDeclaration(node) || ts.isClassDeclaration(node)) &&
      node.name &&
      /^[A-Z]/.test(node.name.text)
    ) {
      elsewhere.add(node.name.text);
    } else if (
      ts.isVariableDeclaration(node) &&
      ts.isIdentifier(node.name) &&
      node.initializer &&
      /^[A-Z]/.test(node.name.text) &&
      !strings.has(node.name.text)
    ) {
      elsewhere.add(node.name.text);
    } else if (ts.isJsxAttribute(node) && node.name.getText() === "htmlFor") {
      const value = staticText(node.initializer, textOf);
      if (value === null) dynamicHtmlFor = true;
      else htmlFor.add(value);
    }
    ts.forEachChild(node, visit);
  };
  // Names bound to text are read before htmlFor, so `htmlFor={ID}` resolves.
  const visitStrings = (node) => {
    if (
      (ts.isVariableDeclaration(node) || ts.isBindingElement(node) || ts.isParameter(node)) &&
      ts.isIdentifier(node.name) &&
      node.initializer
    ) {
      addStrings(node.name.text, node.initializer, node);
    }
    ts.forEachChild(node, visitStrings);
  };
  visitStrings(sourceFile);
  visit(sourceFile);

  return {
    designSystem,
    designSystemNamespaces,
    elsewhere,
    reactNamespaces,
    reactCreateElement,
    textOf,
    htmlFor,
    dynamicHtmlFor,
  };
}

/** The texts an expression can be, when each of its branches is written out as text. */
function stringValues(expression) {
  const node = unwrap(expression);
  if (!node) return [];
  if (ts.isStringLiteralLike(node)) return [node.text];
  if (ts.isConditionalExpression(node)) {
    return [...stringValues(node.whenTrue), ...stringValues(node.whenFalse)];
  }
  if (
    ts.isBinaryExpression(node) &&
    (node.operatorToken.kind === ts.SyntaxKind.BarBarToken ||
      node.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken)
  ) {
    return stringValues(node.right);
  }
  return [];
}

/** The text an attribute's value is, or null when it is not fixed in the file. */
function staticText(initializer, textOf) {
  if (!initializer) return null;
  if (ts.isStringLiteral(initializer)) return initializer.text;
  if (!ts.isJsxExpression(initializer) || !initializer.expression) return null;
  const node = unwrap(initializer.expression);
  if (ts.isStringLiteralLike(node)) return node.text;
  if (ts.isIdentifier(node)) {
    const values = textOf(node);
    if (values?.length === 1) return values[0];
  }
  return null;
}

/**
 * What a JSX tag names: `{ name, designSystem }`, where `name` is the
 * component's exported name, so `L` imported as `Label as L` and `DS.Label`
 * are both `Label`. A capitalized name that is neither imported nor declared in
 * the file is taken to be the design system's. Null for a tag that is not a
 * name or a namespace member.
 */
function resolveTag(tag, bindings) {
  if (ts.isIdentifier(tag)) {
    const name = tag.text;
    if (bindings.designSystem.has(name)) {
      return { name: bindings.designSystem.get(name), designSystem: true };
    }
    if (!/^[A-Z]/.test(name)) return { name, designSystem: false, intrinsic: true };
    return { name, designSystem: !bindings.elsewhere.has(name) };
  }
  if (
    ts.isPropertyAccessExpression(tag) &&
    ts.isIdentifier(tag.expression) &&
    bindings.designSystemNamespaces.has(tag.expression.text)
  ) {
    return { name: tag.name.text, designSystem: true };
  }
  return null;
}

// ---------------------------------------------------------------------------
// Color in text

/**
 * Hex colors in a text, where the text shows the hex is a color:
 *
 * 1. the whole text is the hex (`"#fff"`);
 * 2. the text is a CSS value made of lengths, a few keywords and colors
 *    (`"1px solid #e5e7eb"`, `"0 0 0 1px #000"`);
 * 3. the hex is inside a Tailwind arbitrary value (`bg-[#fff]`);
 * 4. the hex follows a CSS property that takes a color (`color: #fff`);
 * 5. the hex is an argument of a CSS function that takes colors
 *    (`linear-gradient(#fff, #000)`).
 *
 * A `#` and hex digits anywhere else, such as an issue number in a sentence
 * ("see #123", "fixes #abc"), is not a color.
 */
function hexColors(text, arbitrarySpans) {
  const found = [];
  const trimmed = text.trim();
  const wholeValue = HEX_WHOLE.test(trimmed) || isCssValue(trimmed);
  for (const match of text.matchAll(HEX)) {
    const at = match.index;
    if (
      wholeValue ||
      arbitrarySpans.some(([start, end]) => at >= start && at < end) ||
      CSS_COLOR_PROPERTY.test(text.slice(lastBoundary(text, at), at)) ||
      insideColorFunction(text, at)
    ) {
      found.push(match);
    }
  }
  return found;
}

function lastBoundary(text, at) {
  let index = at - 1;
  while (index >= 0 && !";{}\n".includes(text[index])) index -= 1;
  return index + 1;
}

function isCssValue(text) {
  const tokens = text.split(/[\s,/]+/).filter(Boolean);
  if (tokens.length < 2) return false;
  let hex = false;
  for (const raw of tokens) {
    const token = raw.replace(/^[\w-]*\(/, "").replace(/\)+$/, "");
    if (token === "") continue;
    if (HEX_WHOLE.test(token)) hex = true;
    else if (!CSS_NUMBER.test(token) && !CSS_VALUE_WORDS.has(token.toLowerCase())) return false;
  }
  return hex;
}

function insideColorFunction(text, at) {
  for (const match of text.slice(0, at).matchAll(CSS_COLOR_FUNCTION)) {
    const between = text.slice(match.index + match[0].length, at);
    const open = 1 + (between.match(/\(/g)?.length ?? 0);
    const close = between.match(/\)/g)?.length ?? 0;
    if (open > close) return true;
  }
  return false;
}

/** The spans of a text inside Tailwind arbitrary values, and the named colors in them. */
function arbitraryValues(text) {
  const spans = [];
  const named = [];
  for (const match of text.matchAll(ARBITRARY)) {
    const value = match[1];
    const start = match.index + match[0].length - value.length - 1;
    spans.push([start, start + value.length]);
    if (/^['"]/.test(value)) continue;
    let offset = 0;
    for (const token of value.split(/([_,()/: ])/)) {
      if (NAMED_COLORS.has(token.toLowerCase())) {
        named.push({ index: start + offset, text: token });
      }
      offset += token.length;
    }
  }
  return { spans, named };
}

// ---------------------------------------------------------------------------
// The check of one file

function collectViolations(sourceFile) {
  const found = [];
  const bindings = collectBindings(sourceFile);
  const report = (rule, position, message) => {
    const { line, character } = sourceFile.getLineAndCharacterOfPosition(position);
    found.push({ rule, line: line + 1, column: character + 1, message });
  };

  const resolve = (opening) => resolveTag(opening.tagName, bindings);
  const nameOf = (opening) => resolve(opening)?.name ?? opening.tagName.getText();
  const isLabel = (opening) => {
    const resolved = resolve(opening);
    return opening.tagName.getText() === "Label" || (resolved && LABELS.has(resolved.name));
  };

  const childElements = (node) => {
    const elements = [];
    for (const child of node.children) {
      if (ts.isJsxElement(child)) elements.push(child.openingElement);
      else if (ts.isJsxSelfClosingElement(child)) elements.push(child);
    }
    return elements;
  };

  /**
   * Names the control a child of a field draws: a control written out, one
   * chosen by a condition, or whatever a function the wrapper was given draws.
   */
  const fieldControl = (child) => {
    if (ts.isJsxElement(child) || ts.isJsxSelfClosingElement(child)) {
      const name = nameOf(ts.isJsxElement(child) ? child.openingElement : child);
      return FIELD_CONTROLS.has(name) ? name : null;
    }
    if (ts.isJsxExpression(child) && child.expression) return yieldedControl(child.expression);
    return null;
  };

  const yieldedControl = (expression) => {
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
  };

  const reportRaw = (name, position, how) => {
    if (!Object.hasOwn(rawElements, name)) return;
    report("raw-element", position, `Raw <${name}>${how}. ${useSentence(rawElements[name])}`);
  };

  /** The raw elements a tag held in a name can be. */
  const heldTags = (expression) => {
    const node = unwrap(expression);
    if (ts.isStringLiteralLike(node)) return [node.text];
    if (ts.isIdentifier(node)) return bindings.textOf(node) ?? [];
    return stringValues(node);
  };

  const checkOpening = (opening, element) => {
    const name = opening.tagName.getText();
    const start = opening.getStart(sourceFile);

    if (Object.hasOwn(rawElements, name)) {
      reportRaw(name, start, "");
    } else if (ts.isIdentifier(opening.tagName)) {
      for (const held of new Set(bindings.textOf(opening.tagName) ?? [])) {
        reportRaw(held, start, ` through <${name}>`);
      }
    }

    const as = attribute(opening, "as");
    if (as) {
      const held =
        as.initializer && ts.isStringLiteral(as.initializer) ? [as.initializer.text] : [];
      if (as.initializer && ts.isJsxExpression(as.initializer) && as.initializer.expression) {
        held.push(...heldTags(as.initializer.expression));
      }
      for (const tag of new Set(held)) reportRaw(tag, as.getStart(sourceFile), ` through as`);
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
      const hasLabel = childElements(element).some(isLabel);
      const control = hasLabel ? element.children.map(fieldControl).find(Boolean) : null;
      if (control) {
        report(
          "field-wrapper",
          start,
          `<${name}> holds a Label and ${control}. ${adviceFor("field-wrapper")}`
        );
      }
    }

    checkControlName(opening, element ?? opening);
    if (element && isLabel(opening) && resolve(opening)?.designSystem) {
      checkLabelNamesSomething(opening, element);
    }
    checkColorAttributes(opening);

    const style = attribute(opening, "style");
    const value = style?.initializer;
    if (value && ts.isJsxExpression(value) && value.expression) {
      const object = unwrap(value.expression);
      if (ts.isObjectLiteralExpression(object)) checkStyle(object);
    }
  };

  /**
   * A control of the design system has a name when the file shows one: an
   * `aria-label` or `aria-labelledby`, a label around it, or a `htmlFor`
   * that matches its fixed `id`. When the file cannot show it either way, the
   * control passes: props are spread on it, its id is computed, a `htmlFor`
   * in the file is computed, it is handed to a component (as a prop, or as the
   * child of a component outside the design system), or it is what a
   * function returns, for whoever calls the function to label.
   */
  const checkControlName = (opening, node) => {
    const resolved = resolve(opening);
    if (!resolved?.designSystem || !NAMED_CONTROLS.has(resolved.name)) return;
    if (hasSpread(opening)) return;
    if (attribute(opening, "aria-label") || attribute(opening, "aria-labelledby")) return;
    const type = attribute(opening, "type");
    if (type && staticText(type.initializer, bindings.textOf) === "hidden") return;

    let parentElement = null;
    let besideLabel = null;
    for (
      let from = node, current = node.parent;
      current;
      from = current, current = current.parent
    ) {
      if (ts.isJsxAttribute(current)) return;
      if (
        ts.isCallExpression(current) &&
        current.arguments.includes(from) &&
        !isFunctionLike(from)
      ) {
        return;
      }
      if (!ts.isJsxElement(current)) continue;
      const wrapper = current.openingElement;
      const wrapperTag = resolve(wrapper);
      if (isLabel(wrapper) || wrapper.tagName.getText() === "label") return;
      if (wrapperTag && NAMING_WRAPPERS.has(wrapperTag.name)) return;
      if (!parentElement) {
        parentElement = wrapper;
        if (!wrapperTag || (!wrapperTag.designSystem && !wrapperTag.intrinsic)) return;
      }
      besideLabel ??= childElements(current).find(
        (sibling) => isLabel(sibling) && !attribute(sibling, "htmlFor")
      );
    }
    if (!parentElement) return;

    const shown = resolved.name;
    const id = attribute(opening, "id");
    const start = opening.getStart(sourceFile);
    if (id) {
      const value = staticText(id.initializer, bindings.textOf);
      if (value === null || bindings.dynamicHtmlFor || bindings.htmlFor.has(value)) return;
      report(
        "control-name",
        start,
        `<${shown}> has id "${value}" and no label in the file has htmlFor="${value}". ${adviceFor("control-name")}`
      );
      return;
    }
    const beside = besideLabel
      ? ` The ${nameOf(besideLabel)} beside it has no htmlFor, so it names nothing.`
      : "";
    report(
      "control-name",
      start,
      `<${shown}> has no accessible name: no id for a label, no aria-label and no label around it.${beside} ${adviceFor("control-name")}`
    );
  };

  /**
   * A label with no `htmlFor` names only a control inside it. One that holds
   * nothing but text, beside other elements, names nothing. When a control of
   * the design system is beside it, the control's own message says so and the
   * label is not reported twice.
   */
  const checkLabelNamesSomething = (opening, element) => {
    if (attribute(opening, "htmlFor") || attribute(opening, "asChild") || hasSpread(opening)) {
      return;
    }
    const holdsElement = (node) => {
      if (ts.isJsxElement(node) || ts.isJsxSelfClosingElement(node)) {
        const inner = ts.isJsxElement(node) ? node.openingElement : node;
        if (!TEXT_ELEMENTS.has(inner.tagName.getText())) return true;
      }
      return ts.forEachChild(node, holdsElement) ?? false;
    };
    if (element.children.some(holdsElement)) return;
    const parent = element.parent;
    if (!ts.isJsxElement(parent)) return;
    const siblings = childElements(parent).filter((sibling) => sibling !== opening);
    if (siblings.length === 0) return;
    const holdsControl = (node) => {
      if (ts.isJsxOpeningElement(node) || ts.isJsxSelfClosingElement(node)) {
        const resolved = resolve(node);
        if (resolved?.designSystem && NAMED_CONTROLS.has(resolved.name)) return true;
      }
      return ts.forEachChild(node, holdsControl) ?? false;
    };
    if (parent.children.some((child) => child !== element && holdsControl(child))) return;
    report(
      "control-name",
      opening.getStart(sourceFile),
      `<${nameOf(opening)}> has no htmlFor and holds no control, so it names nothing beside it. ${adviceFor("control-name")}`
    );
  };

  const checkColorAttributes = (opening) => {
    if (!/^[a-z]/.test(opening.tagName.getText())) return;
    for (const property of opening.attributes.properties) {
      if (!ts.isJsxAttribute(property)) continue;
      if (!COLOR_ATTRIBUTES.has(property.name.getText())) continue;
      const value = staticText(property.initializer, () => undefined);
      if (value === null || !NAMED_COLORS.has(value.trim().toLowerCase())) continue;
      report(
        "color-literal",
        property.getStart(sourceFile),
        `Named color "${value.trim()}" in ${property.name.getText()}. ${adviceFor("color-literal")}`
      );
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

  /**
   * Reads one text of the code. `segments` maps the text to the file: each
   * is `[offset in text, position in file]`, one for each literal part of a
   * template. A substitution reads as `0`, the way a computed length would.
   */
  const checkText = (text, segments) => {
    const position = (index) => {
      let at = segments[0];
      for (const segment of segments) if (segment[0] <= index) at = segment;
      return at[1] + (index - at[0]);
    };
    const colorReport = (index, message) =>
      report("color-literal", position(index), `${message} ${adviceFor("color-literal")}`);

    const { spans, named } = arbitraryValues(text);
    for (const match of hexColors(text, spans)) {
      colorReport(match.index, `Hex color "${match[0]}".`);
    }
    for (const { what, pattern } of COLOR_PATTERNS) {
      for (const match of text.matchAll(pattern)) {
        colorReport(match.index, `${capitalize(what)} "${match[0]}".`);
      }
    }
    for (const { index, text: color } of named) {
      colorReport(index, `Named color "${color}" in a Tailwind arbitrary value.`);
    }
  };

  const checkCreateElement = (call) => {
    const callee = call.expression;
    const isReact =
      (ts.isIdentifier(callee) && bindings.reactCreateElement.has(callee.text)) ||
      (ts.isPropertyAccessExpression(callee) &&
        callee.name.text === "createElement" &&
        ts.isIdentifier(callee.expression) &&
        bindings.reactNamespaces.has(callee.expression.text));
    if (!isReact || call.arguments.length === 0) return;
    for (const tag of new Set(heldTags(call.arguments[0]))) {
      reportRaw(tag, call.getStart(sourceFile), " through createElement");
    }
  };

  const visit = (node) => {
    if (ts.isJsxElement(node)) checkOpening(node.openingElement, node);
    else if (ts.isJsxSelfClosingElement(node)) checkOpening(node, null);
    else if (ts.isCallExpression(node)) checkCreateElement(node);
    else if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) {
      if (!isImportPath(node)) checkText(node.text, [[0, node.getStart(sourceFile) + 1]]);
    } else if (ts.isTemplateExpression(node)) {
      let text = node.head.text;
      const segments = [[0, node.head.getStart(sourceFile) + 1]];
      for (const span of node.templateSpans) {
        text += "0";
        segments.push([text.length, span.literal.getStart(sourceFile) + 1]);
        text += span.literal.text;
      }
      checkText(text, segments);
    }
    ts.forEachChild(node, visit);
  };
  visit(sourceFile);
  return found;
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
    : /\.[cm]?ts$/.test(fileName)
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
