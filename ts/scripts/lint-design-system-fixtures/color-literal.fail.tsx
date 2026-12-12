const STROKE = "#3b82f6";

export function Page() {
  return (
    <div className="bg-red-500 text-white dark:border-zinc-800" data-stroke={STROKE}>
      <span data-fill="rgb(0, 0, 0)" />
    </div>
  );
}
