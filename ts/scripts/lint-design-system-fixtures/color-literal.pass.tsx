import { StatusLabel } from "@antfly/design-system/console";

const STROKE = "var(--chart-1)";

export function Page() {
  return (
    <div className="bg-muted text-muted-foreground border-border" data-stroke={STROKE}>
      <span data-fill="oklch(var(--chart-2))" />
      <StatusLabel status={{ kind: "success", label: "Ready" }} />
    </div>
  );
}
