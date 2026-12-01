import type { QueryHit } from "@antfly/sdk";

export function microsoftSourceResult(hit: QueryHit, searchText = "") {
  const metadata = hit._source?.metadata;
  const source = hit._source?.source;
  if (
    !metadata ||
    typeof metadata !== "object" ||
    Array.isArray(metadata) ||
    !("provider" in metadata) ||
    metadata.provider !== "microsoft_365" ||
    !source ||
    typeof source !== "object" ||
    Array.isArray(source)
  )
    return undefined;
  const record = source as Record<string, unknown>;
  const details = metadata as Record<string, unknown>;
  const path = typeof record.path === "string" ? record.path : "";
  let openUrl: string | undefined;
  let openLabel = "Open in SharePoint";
  let location: string | undefined;
  try {
    const url = new URL(typeof record.uri === "string" ? record.uri : "");
    if (
      url.protocol === "https:" &&
      !url.username &&
      !url.password &&
      !url.port &&
      url.hostname.endsWith(".sharepoint.com") &&
      !/(?:^|\/)download(?:\.aspx)?(?:\/|$)/i.test(decodeURIComponent(url.pathname)) &&
      ![...url.searchParams.keys()].some((key) => /token|authkey|tempauth|download/i.test(key))
    ) {
      openUrl = url.href;
      const parts = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
      if (url.hostname.endsWith("-my.sharepoint.com")) {
        openLabel = "Open in OneDrive";
        location = ["OneDrive", ...(parts[0] === "personal" ? parts.slice(2) : parts)].join(" › ");
      } else {
        const namedSite = parts[0] === "sites" || parts[0] === "teams";
        location = [namedSite ? parts[1] : url.hostname, ...parts.slice(namedSite ? 2 : 0)]
          .filter(Boolean)
          .join(" › ");
      }
    }
  } catch {
    /* Invalid provenance must not become a browser link. */
  }
  const matches = hit.hierarchy?.matches ?? [];
  const text = matches
    .slice(0, 16)
    .map((match) => {
      const value = match._source?.$ ?? match._source?.text;
      return typeof value === "string" ? value : "";
    })
    .filter(Boolean)
    .join(" ")
    .replace(/\s+/g, " ")
    .trim();
  const terms = searchText
    .toLocaleLowerCase()
    .replaceAll('"', "")
    .split(/\s+/)
    .filter((term) => term.length > 2)
    .slice(0, 8);
  const lowered = text.toLocaleLowerCase();
  const positions = terms.map((term) => lowered.indexOf(term)).filter((position) => position >= 0);
  const phrase = searchText.toLocaleLowerCase().replaceAll('"', "").trim();
  const phrasePosition = phrase ? lowered.indexOf(phrase) : -1;
  const matchPosition =
    phrasePosition >= 0 ? phrasePosition : positions.length ? Math.min(...positions) : 0;
  const start = Math.max(0, matchPosition - 80);
  const snippet = text
    ? `${start ? "…" : ""}${text.slice(start, start + 240)}${start + 240 < text.length ? "…" : ""}`
    : undefined;
  const modified =
    typeof details.modified_at === "string" && Number.isFinite(Date.parse(details.modified_at))
      ? new Date(details.modified_at)
      : undefined;
  return {
    title: path.split("/").at(-1) || "Microsoft document",
    path,
    location,
    openUrl,
    openLabel,
    snippet,
    modified,
    fileType: path.match(/\.([a-z0-9]{1,8})$/i)?.[1].toUpperCase(),
  };
}
