import assert from "node:assert/strict";
import test from "node:test";
import { powerLimitGroups } from "../view/power-limits.ts";

test("identical per-GPU limits share a lane, while different limits remain separate", () => {
  const attempt = { powerControl: { status: "available", initialLimitsWatts: { A: 400, B: 400 },
    events: [{ tSeconds: .4, limitsWatts: { A: 220, B: 220 } }, { tSeconds: 753, limitsWatts: { A: 400, B: 400 } }] } };
  const groups = powerLimitGroups(attempt, 750);
  assert.deepEqual(groups, [{ gpuUUIDs: ["A", "B"], points: [{ t: 0, v: 400 }, { t: .4, v: 220 }, { t: 750, v: 220 }] }]);
  attempt.powerControl.events[0].limitsWatts.B = 300;
  assert.equal(powerLimitGroups(attempt, 750).length, 2);
});

test("a pre-t0 decision supplies the boundary without fabricating a new zero-second action", () => {
  const attempt = { powerControl: { status: "available", initialLimitsWatts: { A: 400 },
    events: [{ tSeconds: -2, limitsWatts: { A: 220 } }] } };
  assert.deepEqual(powerLimitGroups(attempt, 720)[0].points, [{ t: 0, v: 220 }, { t: 720, v: 220 }]);
  assert.deepEqual(powerLimitGroups({}, 720), []);
});
