import { Checkbox, Input, Label } from "@antfly/design-system";
import { FormField } from "@antfly/design-system/console";

export function Page() {
  return (
    <div>
      <FormField label="Name" htmlFor="name">
        <Input id="name" />
      </FormField>
      <div className="flex items-center gap-2">
        <Checkbox id="all" />
        <Label htmlFor="all">Every table</Label>
      </div>
    </div>
  );
}
