import { Button } from "@antfly/design-system";
import { CodeValue } from "@antfly/design-system/console";

export function Page() {
  return (
    <div>
      <CodeValue value="{}" label="Filter" />
      <Button type="button">Save</Button>
      <svg aria-hidden="true" viewBox="0 0 10 10">
        <circle cx={5} cy={5} r={4} className="fill-chart-1" />
        <path d="M0,0 L10,10" stroke="currentColor" />
      </svg>
    </div>
  );
}
