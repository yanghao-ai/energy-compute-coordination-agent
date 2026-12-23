import path from "node:path";
import { loadDynamicSnapshot } from "@/lib/dynamic-data";
import { dynamicCatalogue } from "@/lib/dynamic-catalogue";
import { MetadataError, readMetadata, updateMetadata } from "@/lib/run-metadata.mjs";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";
const headers = { "Cache-Control": "no-store" };
const metadataFile = () => {
  const file = process.env.ENERGYOPS_DYNAMIC_METADATA_FILE ?? path.join(process.cwd(), "settings", "dynamic-run-metadata.json");
  if (!path.isAbsolute(file)) throw new MetadataError(422, "compare.invalidMetadata");
  return file;
};
function failure(error: unknown) {
  return Response.json({ error: error instanceof MetadataError ? error.message : "compare.saveFailed" },
    { status: error instanceof MetadataError ? error.status : 503, headers });
}
export async function GET() {
  try { return Response.json({ metadata: await readMetadata(metadataFile(), "dynamic") }, { headers }); }
  catch (error) { return failure(error); }
}
export async function POST(request: Request) {
  try {
    const origin = request.headers.get("origin");
    if (!origin || !URL.canParse(origin) || !/^https?:$/.test(new URL(origin).protocol)
      || new URL(origin).host.toLowerCase() !== request.headers.get("host")?.toLowerCase()
      || !request.headers.get("content-type")?.startsWith("application/json")) {
      return Response.json({ error: "compare.invalidEdit" }, { status: 403, headers });
    }
    if (Number(request.headers.get("content-length")) > 32768) {
      return Response.json({ error: "compare.invalidEdit" }, { status: 413, headers });
    }
    const raw = await request.text();
    if (raw.length > 32768) return Response.json({ error: "compare.invalidEdit" }, { status: 413, headers });
    let action;
    try { action = JSON.parse(raw); }
    catch { return Response.json({ error: "compare.invalidEdit" }, { status: 400, headers }); }
    const runs = dynamicCatalogue(await loadDynamicSnapshot()).rounds.flatMap(round => round.runs);
    return Response.json({ metadata: await updateMetadata(metadataFile(), action, runs, "dynamic") }, { headers });
  } catch (error) { return failure(error); }
}
