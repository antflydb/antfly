/**
 * Console formatters. Every date, relative time and enum value a console page
 * shows goes through one of these, so the same value reads the same everywhere.
 */

import { formatDistanceToNowStrict } from "date-fns";

export type DateInput = string | number | Date | null | undefined;

const dateFormat = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  year: "numeric",
});

const dateTimeFormat = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  year: "numeric",
  hour: "numeric",
  minute: "2-digit",
});

const dateTimeSecondsFormat = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  year: "numeric",
  hour: "numeric",
  minute: "2-digit",
  second: "2-digit",
});

const calendarDateFormat = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  year: "numeric",
  timeZone: "UTC",
});

const calendarMonthFormat = new Intl.DateTimeFormat("en-US", {
  month: "long",
  year: "numeric",
  timeZone: "UTC",
});

function toDate(value: DateInput): Date | null {
  if (value === null || value === undefined || value === "") return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

const timeFormat = new Intl.DateTimeFormat("en-US", { hour: "numeric", minute: "2-digit" });

/** Intl separates the time and the day period with a narrow no-break space. */
function plainSpaces(text: string): string {
  return text.replace(/[  ]/g, " ");
}

/** "Jan 9, 2024". Returns an empty string when there is no date. */
export function formatDate(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(dateFormat.format(date)) : "";
}

/** "Jan 9, 2024, 4:00 PM". Returns an empty string when there is no date. */
export function formatDateTime(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(dateTimeFormat.format(date)) : "";
}

/**
 * "Jan 9, 2024, 4:00:07 PM". For a record of something a program did, such as
 * a request. Returns an empty string when there is no date.
 */
export function formatDateTimeSeconds(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(dateTimeSecondsFormat.format(date)) : "";
}

/**
 * "Jan 9, 2024", for a value that is a calendar day counted in UTC and not a
 * moment: a day a count is kept for. It reads as that
 * day wherever the browser is. Returns an empty string when there is no date.
 */
export function formatCalendarDate(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(calendarDateFormat.format(date)) : "";
}

/** "January 2024", for a calendar month counted in UTC. Empty when there is no date. */
export function formatCalendarMonth(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(calendarMonthFormat.format(date)) : "";
}

/**
 * "4:00 PM". Only for the time axis of a chart whose range is shorter than a day.
 * Returns an empty string when there is no date.
 */
export function formatTime(value: DateInput): string {
  const date = toDate(value);
  return date ? plainSpaces(timeFormat.format(date)) : "";
}

/**
 * "3 hours ago". Only for "last used" and "last run" values. Every other date
 * uses formatDate or formatDateTime. Returns "Never" when there is no date.
 */
export function formatRelative(value: DateInput): string {
  const date = toDate(value);
  if (!date) return "Never";
  if (Math.abs(Date.now() - date.getTime()) < 60_000) return "Just now";
  return formatDistanceToNowStrict(date, { addSuffix: true });
}

/** Turns an enum value into sentence-case words: "read_write" becomes "Read write". */
export function humanize(value: string | null | undefined): string {
  if (!value) return "";
  const words = value
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/[_\-.]+/g, " ")
    .trim()
    .toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

/**
 * A title or label as it reads in the middle of a sentence: "Keys" becomes
 * "keys". Only the first letter is lowered, and only when the letter after it
 * is lower case, so a name that starts with an acronym is kept as it is
 * written: "OAuth clients", "SCIM tokens", "DNS record".
 */
export function midSentence(title: string): string {
  const first = title.charAt(0);
  const second = title.charAt(1);
  const secondIsLower =
    second !== "" && second === second.toLowerCase() && second !== second.toUpperCase();
  return secondIsLower ? first.toLowerCase() + title.slice(1) : title;
}

/** Binary units, so the same bytes read the same everywhere. */
const BYTE_UNITS = ["B", "KiB", "MiB", "GiB", "TiB"];

/**
 * "1.2 GiB". A size in the largest unit that keeps it above one, with one
 * decimal below a hundred. Returns an empty string when the size is not known.
 */
export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || !Number.isFinite(bytes) || bytes < 0) return "";
  let size = bytes;
  let unit = 0;
  while (size >= 1024 && unit < BYTE_UNITS.length - 1) {
    size /= 1024;
    unit += 1;
  }
  const digits = unit === 0 || size >= 100 ? 0 : 1;
  return `${size.toFixed(digits)} ${BYTE_UNITS[unit]}`;
}

function finite(value: number | null | undefined): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

/**
 * "12,500". A count, with the thousands grouped. `maximumFractionDigits` is 0
 * for a count of things, and more for a measurement ("1,204.5").
 */
export function formatCount(value: number | null | undefined, maximumFractionDigits = 0): string {
  return new Intl.NumberFormat("en-US", { maximumFractionDigits }).format(finite(value));
}
