import { Button } from "@antfly/design-system";

export function Page({ onOpen }: { onOpen: () => void }) {
  return (
    <div>
      <Button type="button" onClick={onOpen}>
        Open
      </Button>
      <div role="presentation" onClick={onOpen} />
    </div>
  );
}
