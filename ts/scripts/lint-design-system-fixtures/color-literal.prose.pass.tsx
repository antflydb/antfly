const NOTES = [
  "See #123 for the reason.",
  "This fixes #abc in the parser.",
  "The #fed rule keeps the old order.",
  "Closes #42 and #43",
  `Release ${"1.2"} fixes #beef`,
];

export function Page() {
  return <ul data-notes={NOTES.join("\n")} title="Issue #456 is open" />;
}
