/**
 * Text written into code and commands a person copies. Each helper turns any
 * string into a literal that reads back as exactly that string, and that
 * cannot end the literal early in the place it is pasted.
 */

/**
 * A JavaScript string literal of a value. Angle brackets and the line and
 * paragraph separators are escaped too, so the literal is safe inside an
 * inline script or HTML as well as in a source file.
 */
export function jsStringLiteral(value: string): string {
  return JSON.stringify(value)
    .replace(/</g, "\\u003c")
    .replace(/>/g, "\\u003e")
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
}

/** A JavaScript array expression of string literals. */
export function jsStringArray(values: readonly string[]): string {
  return `[${values.map(jsStringLiteral).join(", ")}]`;
}

/**
 * A JSX prop that holds a string, as an expression: `name={"value"}`. A quoted
 * JSX attribute reads no backslash escapes, so a string goes in braces.
 */
export function jsxStringProp(name: string, value: string): string {
  return `${name}={${jsStringLiteral(value)}}`;
}

/** A JSX prop that holds an array of strings: `name={["a", "b"]}`. */
export function jsxStringArrayProp(name: string, values: readonly string[]): string {
  return `${name}={${jsStringArray(values)}}`;
}

const SHELL_BARE = /^[A-Za-z0-9_./:@%+=,-]+$/;

/**
 * A word as a POSIX shell reads it. A plain name is left bare. Anything else
 * is single-quoted, with each single quote written as `'\''`.
 */
export function shellQuote(value: string): string {
  if (SHELL_BARE.test(value) && !value.startsWith("-")) return value;
  return `'${value.replace(/'/g, "'\\''")}'`;
}
