import assert from "node:assert/strict";
import test from "node:test";
import { inDimension, resourceMode, resourceParts } from "../view/strategies.ts";

test("dimension filtering includes every historical replica policy and separates power and priority runs", () => {
  const groups = ["P", "F", "K", "V", "A", "W", "G", "Z", "R"];
  assert.deepEqual(groups.filter(group => inDimension(group, "power-shaping")), groups.slice(0, 7));
  assert.deepEqual(groups.filter(group => inDimension(group, "power-steering")), ["Z"]);
  assert.deepEqual(groups.filter(group => inDimension(group, "workload-priority")), ["R"]);
  assert.deepEqual(groups.filter(group => inDimension(group, null)), groups);
});

test("Z selections replace only resource lanes, including repeated Z and cross-dimension comparisons", () => {
  assert.equal(resourceMode(["Z"]), "power");
  assert.equal(resourceMode(["Z", "Z"]), "power");
  assert.equal(resourceMode(["P", "Z"]), "mixed");
  assert.equal(resourceMode(["Z", "R"]), "mixed");
  assert.equal(resourceMode(["P", "A", "F"]), "replicas");
});

test("mixed resource sections put priority scheduling before other strategy tracks", () => {
  assert.deepEqual(resourceParts(["R", "P"]), ["load", "priority", "replicas"]);
  assert.deepEqual(resourceParts(["Z", "R"]), ["load", "priority", "power"]);
  assert.deepEqual(resourceParts(["P", "Z", "R"]), ["load", "priority", "replicas", "power"]);
});
