import type { Metadata } from "next";
import "@fontsource/ibm-plex-sans/400.css";
import "@fontsource/ibm-plex-sans/600.css";
import "@fontsource/ibm-plex-mono/400.css";
import "@fontsource/noto-sans-sc/400.css";
import "@fontsource/noto-sans-sc/600.css";
import "./globals.css";
import { I18nProvider } from "@/components/I18nProvider";
import { loadI18n } from "@/view/i18n-server";
import { createI18n } from "@/lib/i18n";

export async function generateMetadata(): Promise<Metadata> {
  const { locale, messages } = await loadI18n();
  const { t } = createI18n(locale, messages);
  return { title: `Aitra CPCA · ${t("dynamic.title")}`, description: t("dynamic.intro") };
}

export default async function RootLayout({ children }: { children: React.ReactNode }) {
  const { locale, messages } = await loadI18n();
  return <html lang={locale}>
    <body><I18nProvider locale={locale} messages={messages}>{children}</I18nProvider></body>
  </html>;
}
