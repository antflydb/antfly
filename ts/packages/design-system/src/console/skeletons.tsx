import { Skeleton } from "@/components/ui/skeleton";
import { PageColumn } from "./page-parts";

const rowKeys = ["a", "b", "c", "d", "e"];

function HeaderSkeleton({ action = true }: { action?: boolean }): React.JSX.Element {
  return (
    <div className="flex items-end justify-between gap-4">
      <div className="flex flex-col gap-2">
        <Skeleton className="h-8 w-48" />
        <Skeleton className="h-4 w-72" />
      </div>
      {action ? <Skeleton className="h-9 w-28" /> : null}
    </div>
  );
}

/** The table of a list page while it loads. */
export function TableSkeleton({ rows = 5 }: { rows?: number }): React.JSX.Element {
  return (
    <div className="flex flex-col" role="status" aria-label="Loading">
      <Skeleton className="mb-2 h-4 w-full max-w-md" />
      {rowKeys.slice(0, rows).map((key) => (
        <div key={key} className="flex items-center gap-6 border-b py-4 last:border-0">
          <Skeleton className="h-4 w-40" />
          <Skeleton className="h-4 w-20" />
          <Skeleton className="h-4 flex-1" />
        </div>
      ))}
    </div>
  );
}

export function ListPageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton />
      <TableSkeleton />
    </PageColumn>
  );
}

export function DetailPageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton />
      <div className="flex flex-col" role="status" aria-label="Loading">
        {rowKeys.map((key) => (
          <div key={key} className="flex gap-6 border-b py-3 last:border-0">
            <Skeleton className="h-4 w-32" />
            <Skeleton className="h-4 w-56" />
          </div>
        ))}
      </div>
      <TableSkeleton rows={3} />
    </PageColumn>
  );
}

/** The tiles of a catalog while what can be added is still being worked out. */
export function CatalogSkeleton(): React.JSX.Element {
  return (
    <div
      role="status"
      aria-label="Loading"
      className="grid grid-cols-[repeat(auto-fill,minmax(min(100%,15rem),1fr))] gap-3"
    >
      {["a", "b", "c", "d", "e", "f"].map((key) => (
        <Skeleton key={key} className="h-28 w-full" />
      ))}
    </div>
  );
}

/** A catalog on its own page, before it is known what can be added. */
export function CatalogPageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton />
      <div className="flex flex-col gap-5">
        <Skeleton className="h-5 w-40" />
        <CatalogSkeleton />
      </div>
    </PageColumn>
  );
}

/**
 * A page before it is known what type of page it is: the header alone. A
 * layout that has to wait shows it, so the page's own skeleton that follows
 * changes nothing that was already drawn.
 */
export function PageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <div role="status" aria-label="Loading">
        <HeaderSkeleton action={false} />
      </div>
    </PageColumn>
  );
}

function FormSectionsSkeleton(): React.JSX.Element {
  return (
    <div className="flex flex-col gap-10" role="status" aria-label="Loading">
      {rowKeys.slice(0, 3).map((key) => (
        <div key={key} className="flex flex-col gap-3">
          <Skeleton className="h-5 w-40" />
          <Skeleton className="h-9 w-full max-w-md" />
          <Skeleton className="h-9 w-full max-w-md" />
        </div>
      ))}
    </div>
  );
}

export function CreatePageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton />
      <FormSectionsSkeleton />
    </PageColumn>
  );
}

export function SettingsPageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton action={false} />
      <FormSectionsSkeleton />
    </PageColumn>
  );
}

export function WorkbenchPageSkeleton(): React.JSX.Element {
  return (
    <PageColumn>
      <HeaderSkeleton action={false} />
      <div className="flex flex-col gap-4" role="status" aria-label="Loading">
        <Skeleton className="h-9 w-full max-w-md" />
        <Skeleton className="h-24 w-full max-w-2xl" />
        <Skeleton className="h-9 w-28" />
      </div>
      <div className="flex flex-col gap-3">
        <Skeleton className="h-5 w-24" />
        <Skeleton className="h-4 w-full max-w-md" />
      </div>
    </PageColumn>
  );
}
