import { Input, Label } from "@antfly/design-system";

export function Page() {
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor="name">Name</Label>
      <Input id="name" />
    </div>
  );
}
