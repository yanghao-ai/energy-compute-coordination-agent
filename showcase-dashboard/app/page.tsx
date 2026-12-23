import { DeploymentsPage } from "@/components/DeploymentsPage";

export const dynamic = "force-dynamic";

export default async function Page({ searchParams }: { searchParams: Promise<{ deployment?: string | string[] }> }) {
  const { deployment } = await searchParams;
  return <DeploymentsPage selectedKey={typeof deployment === "string" ? deployment : null} />;
}
