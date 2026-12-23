import assert from "node:assert/strict";
import test from "node:test";
import { filterDynamicCandidates } from "../lib/dynamic-catalogue.ts";
import { inDimension, STRATEGY } from "../view/strategies.ts";

test("deployment and run search share strategy, alias and identity matches within dimension and group filters", () => {
  const runs = ["R", "K", "Z"].map(group => ({
    id: `attempt-${group}`, runID: `run-${group}`, group, comparisonID: "round-42",
    deployment: { clusterID: "target", namespace: "energyops", name: "capacity-model", servedModel: "model-x", uid: "deployment-uid" },
  }));
  const names = { R: "Native Request Priority", K: `${STRATEGY.K.short} KEDA/HPA-num_requests_waiting`, Z: "Zeus" };
  const aliases = { "attempt-R": "三副本优先级", "attempt-K": "Queue demo" };
  const search = (query, dimension = null, group = "") => filterDynamicCandidates(
    runs.filter(run => inDimension(run.group, dimension)),
    { query, group, deployment: "", replicas: "", since: "", until: "" }, names, aliases);
  assert.deepEqual(search("  native REQUEST  ").map(run => run.group), ["R"]);
  assert.deepEqual(search("三副本").map(run => run.group), ["R"]);
  assert.deepEqual(search("queue DEMO").map(run => run.group), ["K"]);
  assert.deepEqual(search("num_requests_waiting").map(run => run.group), ["K"]);
  assert.deepEqual(search("KEDA · queue").map(run => run.group), ["K"]);
  for (const query of ["energyops", "TARGET", "capacity-model", "model-x", "deployment-uid", "round-42", "  "]) {
    assert.equal(search(query).length, 3, query);
  }
  assert.deepEqual(search("attempt-Z").map(run => run.group), ["Z"]);
  assert.equal(search("Native", "power-shaping").length, 0);
  assert.equal(search("Queue", "power-shaping", "K").length, 1);
  assert.equal(search("Queue", "power-shaping", "P").length, 0);
  assert.equal(search("not-found").length, 0);
});
