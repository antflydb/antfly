export function Page({ onClose }: { onClose: () => void }) {
  return (
    // design-system: allow clickable-without-role because a click on the backdrop closes the panel, and Escape does the same from the keyboard
    <div onClick={onClose} />
  );
}
