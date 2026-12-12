# Changelog

## Unreleased

### Force graph viewport

- `ForceGraph` takes `keepViewport`. With it, the person's pan and zoom are kept through
  new data that shares a node with the graph on screen, through a resize and through a
  selection. Data that shares no node with the graph on screen is fitted to the view, as
  the first graph is. The layout keeps the first size the graph had, so a resize does not
  move the nodes. Without `keepViewport`, every new layout is fitted to the view as before.

### Layout

- Selecting a node, and passing new `renderNode` or `renderTooltip` functions, no longer
  runs the force layout again or fits the view again. The nodes keep their places, and
  only what they show changes. The layout runs again when the data, the size, the layout
  options, the node size or the type colors change.

### Search

- The search field is named "Search nodes" and its clear button "Clear search" for
  assistive technology. The clear button is the design system's `Button`, so it shows the
  design system's focus ring and hover color.
- The legend swatches and node colors are set through a CSS custom property, and draw the
  same colors as before.
