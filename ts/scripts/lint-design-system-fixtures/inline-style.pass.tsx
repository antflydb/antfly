import type { CSSProperties } from "react";

export function Page({ share, color, x }: { share: number; color: string; x: number }) {
  return (
    <div>
      <span className="bg-(--swatch)" style={{ "--swatch": color } as CSSProperties} />
      <span className="block h-2 bg-primary" style={{ width: `${share * 100}%` }} />
      <span style={{ width: "40%", margin: 0, height: "2rem" }} />
      <div style={{ transform: `translate(${x}px, 0)`, opacity: 0.5 }} />
      <svg aria-hidden="true" width="24" height="8" viewBox="0 0 24 8" />
    </div>
  );
}
