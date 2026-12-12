import { notFound } from "next/navigation";
import { Suspense } from "react";
import { WorkbenchDemo } from "@/components/workbench-demo";
import { WORKBENCH_DEMOS } from "@/lib/workbench-demos";

export function generateStaticParams() {
  return WORKBENCH_DEMOS.map((demo) => ({ layout: demo.layout }));
}

interface PageProps {
  params: Promise<{ layout: string }>;
}

export default async function WorkbenchDemoPage({ params }: PageProps) {
  const { layout } = await params;
  const demo = WORKBENCH_DEMOS.find((entry) => entry.layout === layout);
  if (!demo) notFound();
  return (
    // The demo reads its view from the address, which is known only in the browser.
    <Suspense fallback={null}>
      <WorkbenchDemo layout={demo.layout} />
    </Suspense>
  );
}
