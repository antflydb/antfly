"use client";

import { AlertCircle } from "lucide-react";
import { useId } from "react";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import { CodeValue } from "./copy-value";
import { BackLabel } from "./page-parts";
import { ConsoleLink as Link } from "./provider";

export interface PageErrorProps {
  /** What failed to load, as a sentence fragment: "Unable to load keys". */
  title: string;
  /** The reason, when one is known. */
  message?: string;
  /**
   * What the server answered, shown as data in a code block under the alert.
   * For a request the person wrote as JSON, where the answer says what to fix.
   */
  data?: { label: string; value: string };
  onRetry: () => void;
  retrying?: boolean;
  /** A way out when retrying cannot help. */
  back?: { label: string; href: string };
}

/** An alert with a retry, shown in place of the content that failed. */
export function PageError({
  title,
  message,
  data,
  onRetry,
  retrying = false,
  back,
}: PageErrorProps): React.JSX.Element {
  // A page can show several of these, each with a button named "Retry". The
  // title says which one a button belongs to.
  const titleId = useId();
  return (
    <div className="flex flex-col gap-4">
      <Alert variant="destructive">
        <AlertCircle aria-hidden="true" />
        <AlertTitle id={titleId}>{title}</AlertTitle>
        {message ? <AlertDescription>{message}</AlertDescription> : null}
      </Alert>
      {data ? <CodeValue value={data.value} label={data.label} /> : null}
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          variant="outline"
          onClick={onRetry}
          disabled={retrying}
          aria-describedby={titleId}
        >
          {retrying ? <Spinner aria-hidden="true" /> : null}
          Retry
        </Button>
        {back ? (
          <Button asChild variant="outline">
            <Link href={back.href}>
              <BackLabel>{back.label}</BackLabel>
            </Link>
          </Button>
        ) : null}
      </div>
    </div>
  );
}
