import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const chartSource = readFileSync(new URL("../../../crates/live_viewer/src/ui/strategy_chart.js", import.meta.url), "utf8");
const viewerSource = readFileSync(new URL("../../../crates/live_viewer/src/ui/viewer.js", import.meta.url), "utf8");

function charts() {
  const context = vm.createContext({});
  vm.runInContext(chartSource, context);
  return context;
}

/// The page's chart sampling, with the history already loaded.
function page(history) {
  const context = vm.createContext({
    chartHistory: history, chartLatest: null, scheduled: 0,
    scheduleChartRender() { this.scheduled += 1; },
    finiteOrNull: value => (value == null || !Number.isFinite(Number(value)) ? null : Number(value)),
  });
  vm.runInContext(chartSource, context);
  for (const [start, end] of [
    ["function chartPointFromStatus(", "/// Statuses arrive several times a second"],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  vm.runInContext("scheduleChartRender = function () { scheduled += 1; };", context);
  return context;
}

const SECOND_NS = 1_000_000_000;
const status = (session_id, seconds, pnl, markouts = [[0, -0.5], [1, -0.25]]) => ({
  session_id,
  timestamp_ns: seconds * SECOND_NS,
  pnl,
  markouts: markouts.map(([horizon_seconds, markout_quote]) => ({ horizon_seconds, markout_quote })),
});

test("live statuses sample one point per interval and keep the newest as latest", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 5000, horizons_seconds: [0, 1], points: [] });
  context.appendChartStatus(status("run-1", 100, 1));
  context.appendChartStatus(status("run-1", 102, 2));
  context.appendChartStatus(status("run-1", 105, 3, [[1, -0.75], [0, -1]]));
  context.appendChartStatus(status("run-1", 106, 4));
  const points = context.chartPoints();
  assert.deepEqual(Array.from(points, point => point.pnl), [1, 3, 4]);
  assert.deepEqual(Array.from(points[1].markouts), [-1, -0.75], "markouts follow the horizons' order");
  assert.equal(context.chartHistory.points.length, 2, "the newest status is not a sampled point");
});

test("a new session starts the chart over with its own horizons", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 5000, horizons_seconds: [1], points: [
    { timestamp_ns: 1, pnl: 5, markouts: [1] },
  ] });
  context.appendChartStatus(status("run-2", 200, -1, [[0, 0.1], [1, 0.2], [2, 0.3]]));
  assert.equal(context.chartHistory.session_id, "run-2");
  assert.deepEqual(Array.from(context.chartHistory.horizons_seconds), [0, 1, 2]);
  assert.deepEqual(Array.from(context.chartPoints(), point => point.pnl), [-1]);
});

test("nearest point picks the closer neighbour", () => {
  const { nearestPointIndex } = charts();
  const points = [10, 20, 40].map(ms => ({ timestamp_ns: ms * 1e6 }));
  assert.equal(nearestPointIndex(points, 0), 0);
  assert.equal(nearestPointIndex(points, 14), 0);
  assert.equal(nearestPointIndex(points, 16), 1);
  assert.equal(nearestPointIndex(points, 31), 2);
  assert.equal(nearestPointIndex(points, 99), 2);
  assert.equal(nearestPointIndex([], 5), -1);
});

test("downsampling keeps each bucket's extremes and the newest value", () => {
  const { downsampleMinMax } = charts();
  const values = Array.from({ length: 1000 }, (_, t) => ({ t, v: t === 500 ? 99 : t % 7 }));
  const out = downsampleMinMax(values, 50);
  assert.ok(out.length <= 101);
  assert.ok(out.some(value => value.v === 99), "a one-point spike survives");
  assert.equal(out[out.length - 1], values[values.length - 1]);
  for (let i = 1; i < out.length; i += 1) assert.ok(out[i].t > out[i - 1].t, "stays in time order");
  assert.equal(downsampleMinMax(values.slice(0, 10), 50).length, 10, "short series are drawn as is");
});

test("ticks are round and cover the range", () => {
  const { niceTicks } = charts();
  const ticks = Array.from(niceTicks(-1.99, 0.07));
  assert.ok(ticks[0] <= -1.99 && ticks[ticks.length - 1] >= 0.07);
  assert.ok(ticks.includes(0));
  assert.ok(ticks.every(tick => Math.abs(tick * 2 - Math.round(tick * 2)) < 1e-9), `${ticks}`);
  assert.ok(niceTicks(3, 3).length >= 2, "a flat line still gets an axis");
});

test("the at-fill horizon is labelled", () => {
  const { markoutHorizonLabel } = charts();
  assert.equal(markoutHorizonLabel(0), "fill");
  assert.equal(markoutHorizonLabel(16), "16s");
});

test("tick labels never repeat at small steps", () => {
  const { niceTicks, formatChartTick } = charts();
  const ticks = Array.from(niceTicks(-0.02, 0));
  const labels = ticks.map(tick => formatChartTick(tick, ticks[1] - ticks[0]));
  assert.equal(new Set(labels).size, labels.length, `${labels}`);
  assert.equal(formatChartTick(-1e-12, 0.005), "0.000");
});

test("live points stop at the server's capacity, dropping the oldest", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 5000, capacity: 3, horizons_seconds: [0, 1], points: [] });
  for (const [index, seconds] of [100, 105, 110, 115, 120].entries()) {
    context.appendChartStatus(status("run-1", seconds, index));
  }
  assert.deepEqual(Array.from(context.chartHistory.points, point => point.pnl), [2, 3, 4]);
});

test("a chart of more than a day of six markout lines renders", () => {
  const { renderLineChartSvg, chartValues } = charts();
  // Past the ~125k arguments V8 takes in a call, so a `Math.min(...values)`
  // would throw here.
  const points = Array.from({ length: 25_000 }, (_, index) => ({
    timestamp_ns: (index + 1) * 5 * SECOND_NS,
    markouts: Array.from({ length: 6 }, (_, horizon) => (index % 100) - 50 + horizon),
  }));
  const svg = renderLineChartSvg({
    width: 800,
    xDomain: [5000, points.length * 5000],
    chart: "markout",
    series: Array.from({ length: 6 }, (_, horizon) => ({
      className: `chart-series-${horizon + 1}`,
      values: chartValues(points, point => point.markouts[horizon]),
    })),
    ariaLabel: "markouts",
  });
  // The lines run from -50 (horizon 0) to 54 (horizon 5).
  const [, y0, y1] = svg.match(/data-y0="([^"]+)" data-y1="([^"]+)"/).map(Number);
  assert.ok(y0 <= -50 && y1 >= 54, `the axis covers every line: ${y0}..${y1}`);
});
