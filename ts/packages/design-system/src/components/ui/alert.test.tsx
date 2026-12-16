import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Alert, AlertDescription } from "./alert";

describe("Alert", () => {
  it("is an alert for an error and a status for every other notice", () => {
    render(
      <>
        <Alert variant="destructive">
          <AlertDescription>Failed.</AlertDescription>
        </Alert>
        {(["default", "info", "warning", "success"] as const).map((variant) => (
          <Alert key={variant} variant={variant}>
            <AlertDescription>{variant}</AlertDescription>
          </Alert>
        ))}
        <Alert>
          <AlertDescription>Plain.</AlertDescription>
        </Alert>
      </>
    );
    expect(screen.getAllByRole("alert")).toHaveLength(1);
    expect(screen.getByRole("alert")).toHaveTextContent("Failed.");
    expect(screen.getAllByRole("status")).toHaveLength(5);
  });

  it("takes the caller's own role", () => {
    render(
      <Alert role="alert">
        <AlertDescription>Refused.</AlertDescription>
      </Alert>
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Refused.");
  });
});
