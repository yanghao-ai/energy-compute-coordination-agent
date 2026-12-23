import assert from "node:assert/strict";
import test from "node:test";
import { compatibleDynamicAttempts } from "../lib/dynamic-trends.ts";

const run = changes => ({
  comparisonID: "round-1", traceVerified: true, traceSHA256: "a", formalTraceID: "t", formalRequests: 10,
  deployment: { uid: "d" }, initialReplicas: 2, arrivalMode: "poisson", slo: { ttftP99MaxMs: 2000 },
  stages: [{ name: "low", beginSeconds: 0, endSeconds: 60, startQps: 5, endQps: 5 }], ...changes,
});

test("runs that replay the same requests are comparable whatever their round is called", () => {
  assert.equal(compatibleDynamicAttempts([run(), run({ comparisonID: "manual-k-n2" })]), true);
});

test("runs with other requests, another start or an unverified trace are not comparable", () => {
  for (const changes of [{ traceSHA256: "b" }, { initialReplicas: 1 }, { traceVerified: false }]) {
    assert.equal(compatibleDynamicAttempts([run(), run(changes)]), false, JSON.stringify(changes));
  }
});
