import { ComparePage } from "@/components/ComparePage";

export const dynamic = "force-dynamic";

export default async function Page({ searchParams }: { searchParams: Promise<{ runs?: string | string[] }> }) {
  const { runs } = await searchParams;
  return <ComparePage initialRuns={typeof runs === "string" ? runs : undefined} />;
}
