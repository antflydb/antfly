/**
 * A text filter for a list that loads whole. The text is kept in the address,
 * as `?q=<text>`, beside the order and the page that `sorting.ts` and
 * `paging.ts` read, so a filtered view can be linked to and returned to.
 *
 * These are plain functions, so a server component can call them. The field
 * itself, `ListFilter`, is in `list-filter.tsx`.
 */

/** A text filter, as the address holds it. */
export interface TextFilter {
  /** The text as it was typed, for the field. */
  text: string;
  /** True when the text narrows the list. Pass it to `ListPage` as `filtered`. */
  active: boolean;
  /** Whether a value contains the text. Case is ignored. With no text, everything matches. */
  matches: (value: string | null | undefined) => boolean;
  /**
   * The filter as address values. Pass it to `sortList` as `filters`, so a
   * change of order or page keeps the text.
   */
  params: URLSearchParams;
  /** The address values of the same filter holding other text. Empty text removes it. */
  with: (text: string) => URLSearchParams;
}

/**
 * The text filter the address holds under `name`. `others` are the list's
 * other filters in the address, which a change of text keeps.
 */
export function readTextFilter(
  searchParams: { get: (name: string) => string | null },
  name = "q",
  others?: URLSearchParams
): TextFilter {
  const text = searchParams.get(name) ?? "";
  const needle = text.trim().toLowerCase();
  const withText = (next: string): URLSearchParams => {
    const params = new URLSearchParams(others);
    params.delete(name);
    if (next.trim()) params.set(name, next);
    return params;
  };
  return {
    text,
    active: needle !== "",
    matches: (value) => needle === "" || (value ?? "").toLowerCase().includes(needle),
    params: withText(text),
    with: withText,
  };
}
