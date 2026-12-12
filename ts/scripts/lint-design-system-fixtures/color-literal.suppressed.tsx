/* design-system: allow color-literal because the brand mark keeps its own color in every theme */
const BRAND = "#f5a623";

export function Page() {
  return <div data-brand={BRAND} />;
}
