import * as React from "react";
import { createElement as h } from "react";

const Tag = "button";

export function Page({ asChild, as: Field = "label" }: { asChild: boolean; as?: string }) {
  const Comp = asChild ? React.Fragment : "button";
  return (
    <div>
      {React.createElement("button", { type: "button" }, "Save")}
      {h("input", { type: "text" })}
      <Tag type="button">Open</Tag>
      <Field>Name</Field>
      <Comp>Close</Comp>
      <Box as="table" />
    </div>
  );
}
