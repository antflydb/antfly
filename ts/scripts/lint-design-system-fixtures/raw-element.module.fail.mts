import { createElement } from "react";

export function save(label: string): ReturnType<typeof createElement> {
  return createElement("button", { type: "button" }, label);
}
