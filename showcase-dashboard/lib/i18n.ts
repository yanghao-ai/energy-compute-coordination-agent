export const LOCALE_COOKIE = "energyops-locale";
export type Locale = "zh-CN" | "en-US";
export type Messages = Record<string, string>;
export type Translate = (key: string, values?: Record<string, string | number>) => string;

const STATES: Record<string, string> = {
  up: "state.up", down: "state.down", "scale-up": "state.up", "scale-down": "state.down",
  hold: "state.hold", completed: "state.completed", superseded: "state.superseded",
  incomplete: "state.incomplete",
};

/** From the saved choice or an Accept-Language header. */
export function resolveLocale(value: string | null | undefined): Locale {
  return value?.toLowerCase().startsWith("zh") ? "zh-CN" : "en-US";
}

export function createI18n(locale: Locale, messages: Messages) {
  // English has a second form for exactly one: the same key with ".one".
  const t: Translate = (key, values = {}) =>
    ((String(values.count) === "1" ? messages[`${key}.one`] : undefined) ?? messages[key] ?? key).replace(/\{(\w+)\}/g, (match, name: string) =>
      Object.hasOwn(values, name) ? String(values[name]) : match);
  const number = (value: number | null | undefined, digits = 3) =>
    value == null || !Number.isFinite(value) ? "—"
      : new Intl.NumberFormat(locale, { maximumFractionDigits: digits }).format(value);
  const percent = (value: number | null | undefined) =>
    value == null || !Number.isFinite(value) ? "—"
      : new Intl.NumberFormat(locale, { style: "percent", maximumFractionDigits: 2 }).format(value);
  const dateTime = (at: string | null) => at && Number.isFinite(Date.parse(at))
    ? new Intl.DateTimeFormat(locale, {
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit",
      second: "2-digit", hour12: false, timeZoneName: "short",
    }).format(new Date(at)) : t("common.timeNotRecorded");
  return {
    locale, t, number, percent, dateTime,
    state: (value: string) => STATES[value] ? t(STATES[value]) : value,
  };
}

export type I18n = ReturnType<typeof createI18n>;
