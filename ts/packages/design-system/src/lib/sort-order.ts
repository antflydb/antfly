/**
 * The one ordering rule for tables. Text is compared without regard to case
 * and with the numbers in it in order, so "item 9" comes before "item 10".
 * Numbers and dates are compared by amount. Null, undefined and NaN are
 * missing: a table puts them last in both directions.
 */

const collator = new Intl.Collator(undefined, { sensitivity: "base", numeric: true });

/** True for a value a row does not have. */
export function isMissingSortValue(value: unknown): boolean {
  return (
    value === null || value === undefined || (typeof value === "number" && Number.isNaN(value))
  );
}

function amountOf(value: unknown): number | null {
  if (typeof value === "number") return value;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (value instanceof Date) return value.getTime();
  return null;
}

/** Compares two values that are both present, ascending. */
export function compareSortValues(a: unknown, b: unknown): number {
  const aAmount = amountOf(a);
  const bAmount = amountOf(b);
  if (aAmount !== null && bAmount !== null) {
    return aAmount < bAmount ? -1 : aAmount > bAmount ? 1 : 0;
  }
  return collator.compare(String(a), String(b));
}
