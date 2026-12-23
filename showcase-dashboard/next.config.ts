import type { NextConfig } from "next";
import { networkInterfaces } from "node:os";

const config: NextConfig = {
  // IP-based access must allow the dev WebSocket so React can finish hydration.
  // Dev only: a production build must not record this machine's addresses in its output.
  ...(process.env.NODE_ENV === "development" && {
    allowedDevOrigins: Object.values(networkInterfaces()).flatMap(addresses =>
      (addresses ?? []).filter(address => address.family === "IPv4").map(address => address.address)),
  }),
  agentRules: false,
  devIndicators: false,
  basePath: process.env.BASE_PATH ?? "",
  env: { NEXT_PUBLIC_BASE_PATH: process.env.BASE_PATH ?? "" },
  turbopack: { root: __dirname },
};

export default config;
