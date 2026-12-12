import {
  Button,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@antfly/design-system";
import { useId, useMemo, useState } from "react";
import { BUCKETS_PER_PAGE, drawSeries, formatMeasurement, type Series } from "@/lib/time-series";

/**
 * One series: its name, what its values are, the average drawn as a line,
 * and every bucket as a table. The table is drawn only while it is open, a
 * hundred buckets at a time, so a long series stays light.
 */
export function SeriesChart({ series, measurement }: { series: Series; measurement: string }) {
  const titleId = useId();
  const summaryId = useId();
  const tableId = useId();
  const [open, setOpen] = useState(false);
  const [page, setPage] = useState(0);
  // Another series starts at its first page.
  const [shown, setShown] = useState(series);
  if (shown !== series) {
    setShown(series);
    setPage(0);
  }
  const drawing = useMemo(() => drawSeries(series), [series]);
  const { points } = series;
  const pageCount = Math.max(1, Math.ceil(points.length / BUCKETS_PER_PAGE));
  const current = Math.min(page, pageCount - 1);
  const valuesName = `Values of ${series.key}`;
  const summary =
    drawing.count > 0
      ? `The average runs from ${formatMeasurement(drawing.min)} to ${formatMeasurement(drawing.max)}, between ${points[0]?.at} and ${points.at(-1)?.at}.`
      : "";

  return (
    <section
      aria-labelledby={titleId}
      className="flex min-w-0 flex-col gap-3 rounded-md border p-4"
      data-slot="series-chart"
    >
      <div className="flex flex-col gap-0.5">
        <h3 id={titleId} className="break-all text-sm font-medium text-foreground">
          {series.key}
        </h3>
        <p className="text-xs text-muted-foreground">
          {`Average of ${measurement} in each bucket. Times are UTC.`}
        </p>
      </div>
      {drawing.count > 0 ? (
        <>
          <svg
            role="img"
            aria-label={`Average of ${measurement} over time for ${series.key}`}
            aria-describedby={summaryId}
            viewBox="0 0 800 200"
            className="w-full text-primary"
          >
            <path d={drawing.path} stroke="currentColor" fill="none" strokeWidth="2" />
            {drawing.dots.map((dot) => (
              <circle key={dot.at} cx={dot.x} cy={dot.y} r={3} fill="currentColor" />
            ))}
          </svg>
          <p id={summaryId} className="text-xs text-muted-foreground">
            {summary}
          </p>
        </>
      ) : (
        <p className="text-sm text-muted-foreground">No measurements in this range.</p>
      )}
      <div className="flex flex-col items-start gap-3">
        <Button
          type="button"
          variant="outline"
          size="sm"
          aria-expanded={open}
          aria-controls={tableId}
          aria-label={`${open ? "Hide values" : "Show values"} of ${series.key}`}
          onClick={() => setOpen((was) => !was)}
        >
          {open ? "Hide values" : "Show values"}
        </Button>
        <div id={tableId} className="w-full min-w-0">
          {open ? (
            <div className="flex flex-col gap-2">
              <div
                role="group"
                aria-label={valuesName}
                // biome-ignore lint/a11y/noNoninteractiveTabindex: a long table scrolls, so it must be reachable by keyboard
                tabIndex={0}
                className="max-h-80 w-full overflow-auto"
              >
                <Table aria-label={valuesName}>
                  <TableHeader>
                    <TableRow>
                      <TableHead scope="col">UTC bucket</TableHead>
                      {["Count", "Average", "Min", "Max"].map((header) => (
                        <TableHead key={header} scope="col" className="text-right">
                          {header}
                        </TableHead>
                      ))}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {points
                      .slice(current * BUCKETS_PER_PAGE, (current + 1) * BUCKETS_PER_PAGE)
                      .map((point) => (
                        <TableRow key={point.at} className="hover:bg-transparent">
                          <TableHead scope="row" className="font-mono font-normal text-foreground">
                            {point.at}
                          </TableHead>
                          <TableCell className="text-right">{point.count}</TableCell>
                          <TableCell className="text-right">
                            {formatMeasurement(point.measures.average)}
                          </TableCell>
                          <TableCell className="text-right">
                            {formatMeasurement(point.measures.minimum)}
                          </TableCell>
                          <TableCell className="text-right">
                            {formatMeasurement(point.measures.maximum)}
                          </TableCell>
                        </TableRow>
                      ))}
                  </TableBody>
                </Table>
              </div>
              {pageCount > 1 ? (
                <div className="flex flex-wrap items-center gap-2 text-sm">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={current === 0}
                    onClick={() => setPage(current - 1)}
                  >
                    Previous buckets
                  </Button>
                  <span className="text-muted-foreground">
                    Page {current + 1} of {pageCount}
                  </span>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={current + 1 === pageCount}
                    onClick={() => setPage(current + 1)}
                  >
                    Next buckets
                  </Button>
                </div>
              ) : null}
            </div>
          ) : null}
        </div>
      </div>
    </section>
  );
}
