import { Input, Label } from "@antfly/design-system";

export function Page() {
  return (
    // design-system: allow field-wrapper because the label sits beside the control in a toolbar
    <div className="flex items-center gap-2">
      <Label htmlFor="name">Name</Label>
      <Input id="name" />
    </div>
  );
}
