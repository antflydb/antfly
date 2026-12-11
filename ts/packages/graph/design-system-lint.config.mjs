// The paths the design-system check reads in the graph package. The package is
// published to npm and drawn by other applications, so a fix here must not
// change how a graph looks. See packages/design-system/PRIMITIVES.md for the
// rules and what to use instead.
export default {
  include: ["src"],
  // Files left out until they are rebuilt, each with its reason. The list is
  // meant to shrink.
  legacy: [
    // The minimap's node colors are fixed hex copies of the light theme's chart
    // colors. Theme tokens would change the published minimap in the dark theme.
    "src/utils.ts",
  ],
};
