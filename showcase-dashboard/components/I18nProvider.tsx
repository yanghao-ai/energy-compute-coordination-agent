"use client";

import { createContext, useContext, useMemo, useTransition } from "react";
import { useRouter } from "next/navigation";
import { createI18n, LOCALE_COOKIE } from "@/lib/i18n";
import type { I18n, Locale, Messages } from "@/lib/i18n";

const I18nContext = createContext<I18n | null>(null);

export function I18nProvider({ locale, messages, children }: {
  locale: Locale; messages: Messages; children: React.ReactNode;
}) {
  const value = useMemo(() => createI18n(locale, messages), [locale, messages]);
  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
}

export function useI18n(): I18n {
  const value = useContext(I18nContext);
  if (!value) throw new Error("I18nProvider is required");
  return value;
}

export function LanguageSwitcher() {
  const { locale, t } = useI18n();
  const router = useRouter();
  const [pending, startTransition] = useTransition();
  return <div role="group" aria-label={t("common.language")} className="seg">
    {(["zh-CN", "en-US"] as const).map(language => <button key={language} type="button"
      lang={language} aria-pressed={locale === language} disabled={pending}
      onClick={() => {
        if (locale === language) return;
        document.cookie = `${LOCALE_COOKIE}=${language}; Path=/; Max-Age=31536000; SameSite=Lax${location.protocol === "https:" ? "; Secure" : ""}`;
        startTransition(() => router.refresh());
      }}>{language === "zh-CN" ? "中文" : "EN"}</button>)}
  </div>;
}
