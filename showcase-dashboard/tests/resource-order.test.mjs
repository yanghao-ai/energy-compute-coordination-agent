import assert from "node:assert/strict";
import test from "node:test";
import { resourceLaneLayout, schedulingLanes } from "../view/priority-scheduling.ts";

const sizes = { top: 146, laneHeight: 58, powerHeight: 132, priorityHeight: 112,
  gap: 12, groupGap: 24, labelWidth: 123 };
const priority = (id, name = id) => schedulingLanes({ id }, ["Live", "Batch"], String, name);
const layout = (order, lanes, powerLanes = [], priorityLanes = []) =>
  resourceLaneLayout({ ...sizes, order, lanes, powerLanes, priorityLanes });

test("replica runs follow selection instead of energy-ranked input arrays", () => {
  const lanes = [{ id: "P" }, { id: "A" }, { id: "K" }];
  const before = structuredClone(lanes);
  const selected = layout(["K", "P", "A"], lanes);
  assert.deepEqual(selected.items.map(item => item.run), ["K", "P", "A"]);
  assert.deepEqual(selected.replicaTops, [216, 286, 146]);
  assert.deepEqual(layout(["A", "P", "K"], lanes).items.map(item => item.run), ["A", "P", "K"]);
  assert.deepEqual(lanes, before);
});

test("mixed dimensions stay in selection order with matching replica, power and priority hit coordinates", () => {
  const orders = [["Z", "P", "R"], ["Z", "R", "P"], ["P", "Z", "R"],
    ["P", "R", "Z"], ["R", "Z", "P"], ["R", "P", "Z"]];
  const priorities = priority("R", "Long priority run name that wraps over several lines");
  for (const order of orders) {
    const result = layout(order, [{ id: "P" }], [{ id: "Z-limit", run: "Z" }], priorities);
    assert.deepEqual(result.items.map(item => item.run), order);
    let bottom = sizes.top - sizes.gap;
    for (const item of result.items) {
      assert.ok(item.top >= bottom + sizes.gap);
      if (item.kind === "priority") {
        assert.deepEqual(item.layout.map(row => row.lane.name), ["Live", "Batch"]);
        assert.equal(item.layout[0].header.lines.join(""), priorities[0].runName);
        assert.ok(item.layout[0].top > item.top + item.layout[0].header.lines.length * 17);
        bottom = item.layout.at(-1).top + sizes.priorityHeight;
      } else {
        const height = item.kind === "replica" ? sizes.laneHeight : sizes.powerHeight;
        const tops = item.kind === "replica" ? result.replicaTops : result.powerTops;
        assert.equal(tops[item.index], item.top);
        bottom = item.top + height;
      }
    }
    assert.equal(sizes.top + result.height, bottom);
    assert.deepEqual(result.priorityItems.map(item => item.lane), priorities);
  }
});

test("repeated strategies keep each run's children and GPU limits together across interleaved dimensions", () => {
  const priorities = [...priority("R1"), ...priority("R2", "Long alias ".repeat(10))];
  const powers = [{ id: "Z1-gpu1", run: "Z1" }, { id: "Z2-gpu1", run: "Z2" }, { id: "Z1-gpu2", run: "Z1" }];
  const result = layout(["R2", "Z1", "P2", "R1", "Z2", "P1"], [{ id: "P1" }, { id: "P2" }], powers, priorities);
  assert.deepEqual(result.items.map(item => item.run), ["R2", "Z1", "Z1", "P2", "R1", "Z2", "P1"]);
  assert.deepEqual(result.priorityItems.map(item => item.lane.id), ["R2-live", "R2-batch", "R1-live", "R1-batch"]);
  assert.equal(result.priorityItems.find(item => item.top <= result.priorityItems[2].top + 10
    && item.top + sizes.priorityHeight >= result.priorityItems[2].top + 10).lane.id, "R1-live");
  assert.deepEqual(result.items.filter(item => item.run === "Z1").map(item => item.index), [0, 2]);
  assert.equal(result.powerTops[2], result.powerTops[0] + sizes.powerHeight + sizes.gap);
});
