import { loadDynamicSnapshot } from "@/lib/dynamic-data";
import { dynamicCatalogue } from "@/lib/dynamic-catalogue";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

export async function GET(request: Request): Promise<Response> {
  const headers = { "Cache-Control": "no-store" };
  const ids = new URL(request.url).searchParams.getAll("round");
  if (ids.length > 1 || ids.length === 1 && !/^dynamic-[a-f0-9]{64}$/.test(ids[0])) {
    return Response.json({ error: "Invalid round ID." }, { status: 400, headers });
  }
  try {
    const data = await loadDynamicSnapshot();
    if (ids.length) {
      const round = data.rounds.find(value => value.id === ids[0]);
      return round ? Response.json({ round, exportedAt: data.exportedAt }, { headers })
        : Response.json({ error: "Round not found." }, { status: 404, headers });
    }
    return Response.json(dynamicCatalogue(data), { headers });
  } catch (error) {
    console.error("dynamic archive unavailable:", error);
    return Response.json({ error: "Dynamic archive is unavailable." }, { status: 503, headers });
  }
}
