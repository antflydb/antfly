// The console layer is built from the primitives under src/components/ui,
// which are where raw elements belong and are not read. The table of needs
// and components is checked against primitives.json on every run.
export default {
  include: ["src/console"],
  table: "PRIMITIVES.md",
};
