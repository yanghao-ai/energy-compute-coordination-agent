import assert from "node:assert/strict";
import test from "node:test";
import { schedulingLanes, schedulingBinAt, schedulingLayout } from "../view/priority-scheduling.ts";

test("priority lanes preserve counts and replica colors and use half-open assignment bins", () => {
  const bins = [{ beginSeconds: 0, endSeconds: 30, counts: { A: 3, B: 2 } },
    { beginSeconds: 30, endSeconds: 60, counts: { A: 1, B: 4 } }];
  const attempt = { id: "R", priorityScheduling: { status: "available",
    replicas: [{ uid: "A", name: "pod-a" }, { uid: "B", name: "pod-b" }],
    totals: { live: 10, batch: 5 }, bins: { live: bins, batch: bins.slice(0, 1) } } };
  const lanes = schedulingLanes(attempt, ["Live", "Batch"], index => `Replica ${index}`);
  assert.deepEqual(lanes[0].replicas, lanes[1].replicas);
  assert.equal(lanes[0].total, 10);
  assert.deepEqual(schedulingBinAt(lanes[0], 30), bins[1]);
  assert.equal(schedulingBinAt(lanes[0], 60), null);
  const missing = schedulingLanes({ id: "R" }, ["Live", "Batch"], String);
  assert.equal(missing[0].available, false);
  assert.equal(missing[0].total, null);
  assert.deepEqual(missing[0].bins, []);
});

test("priority headings wrap aliases without changing names, data or child-lane hit positions", () => {
  const first = schedulingLanes({ id: "R1" }, ["Live", "Batch"], String, "长别名".repeat(26));
  const second = schedulingLanes({ id: "R2" }, ["Live", "Batch"], String, "Native Request Priority");
  const lanes = [...first, ...second];
  const { items, height } = schedulingLayout(lanes, 146, 112, 12, 24, 123);
  assert.equal(items[0].header.lines.join(""), first[0].runName);
  assert.ok(items[0].header.lines.length > 1);
  assert.equal(items[1].header, undefined);
  assert.equal(items[2].header.lines.join(""), second[0].runName);
  assert.equal(items[3].header, undefined);
  for (let i = 0; i < items.length; i++) {
    assert.equal(items[i].lane, lanes[i]);
    if (i) assert.ok(items[i].top >= items[i - 1].top + 112 + 12);
    if (items[i].header) assert.ok(items[i].top > items[i].header.top + items[i].header.lines.length * 17);
  }
  assert.equal(146 + height, items.at(-1).top + 112 + 12);
  assert.deepEqual(schedulingLayout([], 146, 112, 12, 24, 123), { items: [], height: 0 });
});
