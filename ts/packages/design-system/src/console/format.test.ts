import { describe, expect, it } from "vitest";
import {
  formatBytes,
  formatCalendarDate,
  formatCalendarMonth,
  formatDate,
  formatDateTime,
  formatDateTimeSeconds,
  formatRelative,
  humanize,
  midSentence,
} from "./index";

describe("console formatters", () => {
  it("formats a date as 'Jan 9, 2024'", () => {
    expect(formatDate(new Date(2024, 0, 9, 16, 0))).toBe("Jan 9, 2024");
  });

  it("formats a date and time as 'Jan 9, 2024, 4:00 PM' with plain spaces", () => {
    expect(formatDateTime(new Date(2024, 0, 9, 16, 0))).toBe("Jan 9, 2024, 4:00 PM");
  });

  it("formats a record's time with seconds, as 'Jan 9, 2024, 4:00:07 PM'", () => {
    expect(formatDateTimeSeconds(new Date(2024, 0, 9, 16, 0, 7))).toBe("Jan 9, 2024, 4:00:07 PM");
    expect(formatDateTimeSeconds(null)).toBe("");
  });

  it("reads a UTC calendar day as that day, wherever the browser is", () => {
    // Midnight UTC is the day before in every zone west of UTC. The day is not moved.
    expect(formatCalendarDate("2026-12-01T00:00:00Z")).toBe("Dec 1, 2026");
    expect(formatCalendarDate("2026-12-31T23:59:59Z")).toBe("Dec 31, 2026");
    expect(formatCalendarMonth("2026-12-01T00:00:00Z")).toBe("December 2026");
    expect(formatCalendarMonth("2027-01-01T00:00:00Z")).toBe("January 2027");
    expect(formatCalendarDate(null)).toBe("");
    expect(formatCalendarMonth(undefined)).toBe("");
  });

  it("returns an empty string for a missing or invalid date", () => {
    expect(formatDate(null)).toBe("");
    expect(formatDate("not a date")).toBe("");
    expect(formatDateTime(undefined)).toBe("");
  });

  it("formats relative time for last used and last run", () => {
    expect(formatRelative(null)).toBe("Never");
    expect(formatRelative(new Date(Date.now() - 5_000))).toBe("Just now");
    expect(formatRelative(new Date(Date.now() - 3 * 60 * 60 * 1000))).toBe("3 hours ago");
  });

  it("turns enum values into sentence-case words", () => {
    expect(humanize("read_write")).toBe("Read write");
    expect(humanize("IN_PROGRESS")).toBe("In progress");
    expect(humanize("readOnly")).toBe("Read only");
    expect(humanize("sync-history")).toBe("Sync history");
    expect(humanize(undefined)).toBe("");
  });

  it("lowers the first letter of a title in a sentence, and keeps an acronym as it is written", () => {
    expect(midSentence("Keys")).toBe("keys");
    expect(midSentence("Group mappings")).toBe("group mappings");
    expect(midSentence("OAuth clients")).toBe("OAuth clients");
    expect(midSentence("DNS records")).toBe("DNS records");
    expect(midSentence("DNS record")).toBe("DNS record");
    expect(midSentence("A")).toBe("A");
    expect(midSentence("")).toBe("");
  });

  it("writes a size in binary units", () => {
    expect(formatBytes(512)).toBe("512 B");
    expect(formatBytes(1536)).toBe("1.5 KiB");
    expect(formatBytes(268435456)).toBe("256 MiB");
    expect(formatBytes(1288490189)).toBe("1.2 GiB");
    expect(formatBytes(2 * 1024 ** 4)).toBe("2.0 TiB");
    expect(formatBytes(null)).toBe("");
    expect(formatBytes(-1)).toBe("");
  });
});
