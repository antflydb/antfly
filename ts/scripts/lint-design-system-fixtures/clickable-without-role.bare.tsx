export function Page({ onClose }: { onClose: () => void }) {
  return (
    // design-system: allow
    <div onClick={onClose} />
  );
}
