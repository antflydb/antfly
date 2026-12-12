const TONE = "red";

export function Page() {
  return (
    <div
      className="data-[color=red]:bg-muted bg-(--swatch) content-['white'] text-[length:var(--size)]"
      data-tone={TONE}
    >
      <svg aria-hidden="true" viewBox="0 0 10 10">
        <circle cx={5} cy={5} r={4} fill="currentColor" stroke="none" />
        <rect width={2} height={2} fill="transparent" />
      </svg>
      <Badge color="red">Ready</Badge>
    </div>
  );
}
