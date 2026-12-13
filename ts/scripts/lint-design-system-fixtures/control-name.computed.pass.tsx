import { Input, Label } from "@antfly/design-system";
import { useId } from "react";

export function Page({ field }: { field: string }) {
  const id = useId();
  return (
    <div>
      <div className="flex gap-2">
        <Label htmlFor={`${id}-${field}`}>Name</Label>
      </div>
      <div className="flex gap-2">
        <Input id="name" />
      </div>
    </div>
  );
}
