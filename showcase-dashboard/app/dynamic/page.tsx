import { Suspense } from "react";
import { RunPage } from "@/components/RunPage";

export const dynamic = "force-dynamic";

export default function Page() {
  return <Suspense><RunPage /></Suspense>;
}
