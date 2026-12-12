import { Button } from "@antfly/design-system";
import { Fragment } from "react";
import { categoryLabel, type PrivacyPreview } from "@/lib/privacy";
import { privacyHighlights } from "@/lib/privacy-highlights";

type SampleField = PrivacyPreview["documents"][number]["fields"][number];

/** The text of a field cut where the findings are. Text whose findings cannot be placed is shown whole. */
function highlighted(field: SampleField) {
  let parts: ReturnType<typeof privacyHighlights>;
  try {
    parts = privacyHighlights(field.original, field.findings);
  } catch {
    parts = [{ text: field.original, categories: [] }];
  }
  let offset = 0;
  return parts.map((part) => {
    const key = String(offset);
    offset += part.text.length;
    return { ...part, key };
  });
}

function countFindings(count: number): string {
  if (count === 0) return "No findings detected";
  return count === 1 ? "1 finding" : `${count} findings`;
}

const TEXT =
  "max-h-64 overflow-auto rounded-md border bg-muted/30 px-3 py-2 text-sm break-words whitespace-pre-wrap";

/**
 * What a policy found in a few documents: each field as it is, with what was
 * found marked, and as search and AI would be given it. A category that
 * reports what is not sensitive can be asked to be surer.
 */
export function PrivacySample({
  preview,
  onRaiseThreshold,
  disabled,
}: {
  preview: PrivacyPreview;
  onRaiseThreshold: (category: string) => void;
  disabled?: boolean;
}) {
  if (preview.documents.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        No documents were sampled. The table may be empty, or may hold no document with these keys.
      </p>
    );
  }
  return (
    <div className="flex w-full min-w-0 flex-col gap-6" data-slot="privacy-sample">
      {preview.external_processing ? (
        <p className="max-w-2xl text-sm text-foreground">
          The producer sent the text of these fields to a provider outside this server.
        </p>
      ) : null}
      {preview.documents.map((document) => (
        <section key={document.document} className="flex min-w-0 flex-col gap-3">
          <h4 className="break-all font-mono text-sm font-medium text-foreground">
            {document.document}
          </h4>
          {(document.fields ?? []).map((field) => {
            const categories = [...new Set(field.findings.map((finding) => finding.category))];
            return (
              <div key={field.field} className="flex min-w-0 flex-col gap-2">
                <p className="text-sm text-muted-foreground">
                  <span className="font-mono text-foreground">{field.field}</span>
                  {`: ${countFindings(field.findings.length)}`}
                </p>
                <dl className="flex min-w-0 flex-col gap-2">
                  <div className="flex min-w-0 flex-col gap-1">
                    <dt className="text-xs text-muted-foreground">As stored</dt>
                    <dd className="min-w-0">
                      <p className={TEXT}>
                        {highlighted(field).map((part) =>
                          part.categories.length > 0 ? (
                            // The category is written after what was found, so it is
                            // read and seen without the color of the mark.
                            <Fragment key={part.key}>
                              <mark className="rounded-sm bg-accent px-0.5 text-accent-foreground">
                                {part.text}
                              </mark>
                              <span
                                className="ms-1 align-super font-sans text-xs font-medium text-muted-foreground"
                                data-slot="privacy-finding-category"
                              >
                                <span className="sr-only"> (</span>
                                {part.categories.map(categoryLabel).join(", ")}
                                <span className="sr-only">)</span>
                              </span>
                            </Fragment>
                          ) : (
                            part.text
                          )
                        )}
                      </p>
                    </dd>
                  </div>
                  <div className="flex min-w-0 flex-col gap-1">
                    <dt className="text-xs text-muted-foreground">With findings replaced</dt>
                    <dd className="min-w-0">
                      <p className={TEXT}>{field.text}</p>
                    </dd>
                  </div>
                </dl>
                {categories.length > 0 ? (
                  <div className="flex flex-col items-start gap-2">
                    <p className="text-xs text-muted-foreground">
                      When a category reports text that is not sensitive, raise its threshold so the
                      detector must be surer.
                    </p>
                    <div className="flex flex-wrap gap-2">
                      {categories.map((category) => (
                        <Button
                          key={category}
                          type="button"
                          variant="outline"
                          size="sm"
                          disabled={disabled}
                          onClick={() => onRaiseThreshold(category)}
                        >
                          {`Raise ${categoryLabel(category).toLowerCase()} threshold`}
                        </Button>
                      ))}
                    </div>
                  </div>
                ) : null}
              </div>
            );
          })}
        </section>
      ))}
    </div>
  );
}
