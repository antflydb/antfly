import * as DS from "@antfly/design-system";
import {
  Checkbox,
  Field,
  FieldLabel,
  Input,
  Label,
  MultiSelect,
  MultiSelectTrigger,
  Select,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { FormField } from "@antfly/design-system/console";
import { Combobox } from "./combobox";

export function Page() {
  return (
    <div>
      <div className="flex gap-2">
        <Input placeholder="Search" />
      </div>
      <Select>
        <SelectTrigger id="kind">
          <SelectValue />
        </SelectTrigger>
      </Select>
      <Field>
        <FieldLabel>Model</FieldLabel>
        <Combobox options={[]} />
      </Field>
      <div className="flex items-center gap-2">
        <Checkbox />
        <Label>Every table</Label>
      </div>
      <FormField label="Indexes">
        <MultiSelect value={[]} onValueChange={() => {}}>
          <MultiSelectTrigger />
        </MultiSelect>
      </FormField>
      <div>
        <DS.Switch />
      </div>
    </div>
  );
}
