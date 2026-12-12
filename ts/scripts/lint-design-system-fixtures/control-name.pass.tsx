import * as DS from "@antfly/design-system";
import {
  Checkbox,
  Input,
  Label,
  RadioGroup,
  Select,
  SelectTrigger,
  Slider,
  Switch,
  Textarea,
} from "@antfly/design-system";
import { FormField } from "@antfly/design-system/console";
import type { ComponentProps } from "react";
import { Card } from "./card";
import { Input as OwnInput } from "./input";

const NAME_ID = "name";

function Toolbar({ children }: { children: React.ReactNode }) {
  return <div>{children}</div>;
}

export function SearchBox() {
  return <Input placeholder="Search" />;
}

export function Spread(props: ComponentProps<typeof Input>) {
  return (
    <div>
      <Input {...props} />
    </div>
  );
}

export function Page({ id, render }: { id: string; render: (node: React.ReactNode) => void }) {
  return (
    <div>
      <div>
        <Input aria-label="Search" />
        <Textarea aria-labelledby="note-title" />
      </div>
      <div className="flex items-center gap-2">
        <Checkbox id="all" />
        <Label htmlFor="all">Every table</Label>
      </div>
      <div>
        <Label>
          On <Switch />
        </Label>
      </div>
      <FormField label="Name" htmlFor={NAME_ID}>
        <Input id={NAME_ID} />
      </FormField>
      <FormField label="Kind">
        {(control) => (
          <Select>
            <SelectTrigger {...control} />
          </Select>
        )}
      </FormField>
      <div>
        <Slider id={id} />
      </div>
      <Toolbar>
        <RadioGroup />
      </Toolbar>
      <Card>
        <DS.Input />
      </Card>
      <div>
        <Input type="hidden" />
        <OwnInput label="Own" />
      </div>
      <Wrapper control={<Input />} />
      {render(<Input />)}
    </div>
  );
}
