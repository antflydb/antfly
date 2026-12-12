import * as DS from "@antfly/design-system";
import { Field, FieldLabel, Input as TextInput, Label as L, Select } from "@antfly/design-system";

export function Page() {
  return (
    <div>
      <div className="flex flex-col gap-1.5">
        <L htmlFor="name">Name</L>
        <TextInput id="name" />
      </div>
      <div className="flex flex-col gap-1.5">
        <DS.Label htmlFor="note">Note</DS.Label>
        <DS.Textarea id="note" />
      </div>
      <Field>
        <FieldLabel htmlFor="kind">Kind</FieldLabel>
        <Select>
          <DS.SelectTrigger id="kind" />
        </Select>
      </Field>
    </div>
  );
}
