/**
 * How the command palette matches typed text to its entries. An entry is
 * matched by its own name, and a page of the sidebar also by the name of its
 * sidebar group, so "playground" finds the pages of "Model playground". A match
 * by name always ranks above a match by group alone.
 */

import { commandScore } from "@antfly/design-system";

/** The highest score a match by group alone can have. A match by name is above it. */
const GROUP_SCORE = 0.25;

function containsText(text: string, query: string): boolean {
  return text.toLowerCase().includes(query);
}

/**
 * The palette's score for an entry, given its name (`value`), the typed text
 * and the names of its sidebar group (`keywords`). Zero hides the entry.
 */
export function paletteScore(value: string, search: string, keywords?: string[]): number {
  const byName = commandScore(value, search);
  if (byName > 0) return 0.5 + byName / 2;
  const query = search.trim().toLowerCase();
  if (query === "" || !keywords) return 0;
  return keywords.some((group) => containsText(group, query)) ? GROUP_SCORE : 0;
}

/** Whether an entry's name, or the name of its sidebar group, contains the typed text. */
export function entryContainsText(
  entry: { label: string; group?: string },
  search: string
): boolean {
  if (search === "") return true;
  const query = search.toLowerCase();
  return (
    containsText(entry.label, query) ||
    (entry.group !== undefined && containsText(entry.group, query))
  );
}

/**
 * The entries in the order the palette lists them for the typed text: best
 * score first, and the sidebar's order between equal scores. The palette
 * renders them in this order, so an entry that reappears as the text changes
 * takes its ranked place.
 */
export function rankEntries<T extends { label: string; group?: string }>(
  entries: T[],
  search: string
): T[] {
  if (search === "") return entries;
  const score = (entry: T) =>
    paletteScore(entry.label, search, entry.group ? [entry.group] : undefined);
  return entries
    .map((entry) => ({ entry, score: score(entry) }))
    .sort((a, b) => b.score - a.score)
    .map(({ entry }) => entry);
}
