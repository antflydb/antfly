import React = require("react");

export function save(label: string): unknown {
  return React.createElement("textarea", { "aria-label": label });
}
