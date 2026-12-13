import { Button } from "@antfly/design-system";
import * as React from "react";

const Tag = "section";

export function Page() {
  const link = document.createElement("a");
  const input = document.createElement("input");
  return (
    <Tag data-link={link.href} data-input={input.type}>
      {React.createElement(Button, { type: "button" }, "Save")}
      <Heading as="h2">Title</Heading>
    </Tag>
  );
}
