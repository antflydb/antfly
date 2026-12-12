import { Input } from "@antfly/design-system";

export function Page() {
  return (
    <div>
      {/* design-system: allow control-name because the region around it is labelled and the input repeats that label */}
      <Input />
    </div>
  );
}
