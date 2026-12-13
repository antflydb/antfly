const BORDER = "1px solid #e5e7eb";
const CSS = `.mark { color: #fff; }`;
const FADE = "linear-gradient(#fff, transparent)";

export function Page({ width }: { width: number }) {
  return (
    <div className="bg-[#fafafa]" data-border={BORDER} data-css={CSS} data-fade={FADE}>
      <span data-shadow={`0 0 ${width}px #000`} />
    </div>
  );
}
