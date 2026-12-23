import "server-only";
import { cookies, headers } from "next/headers";
import { LOCALE_COOKIE, resolveLocale } from "@/lib/i18n";

const loaders = {
  "zh-CN": async () => (await import("../locales/zh-CN.json")).default,
  "en-US": async () => (await import("../locales/en-US.json")).default,
};

export async function loadI18n() {
  const locale = resolveLocale((await cookies()).get(LOCALE_COOKIE)?.value ?? (await headers()).get("accept-language"));
  return { locale, messages: await loaders[locale]() as Record<string, string> };
}
