export function Page() {
  return (
    <div>
      {/* design-system: allow raw-element because the browser's own file input is styled by its label */}
      <input type="file" />
    </div>
  );
}
