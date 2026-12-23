import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { comparisonLabel } from "../lib/comparison-label.ts";
import { createI18n } from "../lib/i18n.ts";

const translate = locale => createI18n(locale, JSON.parse(readFileSync(new URL(`../locales/${locale}.json`, import.meta.url)))).t;

test("saved presentation names follow the selected language without renaming stored comparisons", () => {
  const names = ["3副本", "不同策略维度", "1副本", "12副本"];
  const en = translate("en-US"), zh = translate("zh-CN");
  assert.deepEqual(names.map(name => comparisonLabel(name, en)),
    ["3 replicas", "Cross-strategy dimensions", "1 replica", "12 replicas"]);
  assert.deepEqual(names.map(name => comparisonLabel(name, zh)), names);
  for (const name of ["My comparison", "自定义组合", "3副本-实验二", "03副本"]) {
    assert.equal(comparisonLabel(name, en), name);
    assert.equal(comparisonLabel(name, zh), name);
  }
});
