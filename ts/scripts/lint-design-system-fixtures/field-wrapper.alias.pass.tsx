import * as DS from "@antfly/design-system";
import { Checkbox, Label as L } from "@antfly/design-system";
import { Label } from "./my-label";

export function Page() {
  return (
    <div>
      <div className="flex items-center gap-2">
        <Checkbox id="all" />
        <L htmlFor="all">Every table</L>
      </div>
      <div className="flex items-center gap-2">
        <DS.Switch id="on" />
        <DS.Label htmlFor="on">On</DS.Label>
      </div>
      <Label>Text set beside nothing</Label>
    </div>
  );
}
