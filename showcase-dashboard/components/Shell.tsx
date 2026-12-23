"use client";

import Link from "next/link";
import { LanguageSwitcher, useI18n } from "@/components/I18nProvider";
import { useCatalogue } from "@/view/data";
import { AitraLogo } from "./Logo";
import { Toaster } from "./Toast";

const stamp = (at: string) => new Intl.DateTimeFormat("en-CA", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit",
  hour12: false }).format(new Date(at)).replace(",", "");

export function Shell({ active, children }: { active: "deployments" | "compare"; children: React.ReactNode }) {
  const { t } = useI18n();
  const { data } = useCatalogue();
  return <>
    <header className="topbar">
      <div className="topbar-in">
        <Link href="/" className="brand" lang="en">
          <AitraLogo height={17} />
          <span className="brand-sub">Energy-Compute Coordination Agent</span>
        </Link>
        <nav className="nav" aria-label={t("c.nav")}>
          <Link href="/" aria-current={active === "deployments" ? "page" : undefined}>{t("c.deployments")}</Link>
          <Link href="/compare" aria-current={active === "compare" ? "page" : undefined}>{t("ui.experimentComparison")}</Link>
        </nav>
        <div className="topbar-end">
          {data && <span title={t("dynamic.snapshot")}>{t("c.snapshot")} <span className="tnum">{stamp(data.exportedAt)}</span></span>}
          <LanguageSwitcher />
        </div>
      </div>
    </header>
    <main className="page" id="content">{children}</main>
    <Toaster />
  </>;
}

export function Crumbs({ items }: { items: { label: string; href?: string }[] }) {
  return <nav className="crumbs" aria-label="Breadcrumb">
    {items.map((item, index) => <span key={index} style={{ display: "contents" }}>
      {index > 0 && <span aria-hidden="true">/</span>}
      {item.href ? <Link href={item.href}>{item.label}</Link> : <span>{item.label}</span>}
    </span>)}
  </nav>;
}
