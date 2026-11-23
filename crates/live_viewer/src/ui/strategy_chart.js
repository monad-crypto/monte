// Strategy PnL and markout charts: pure SVG rendering from the history the
// server keeps (`/strategy-history`) plus the live statuses since. The glue
// that loads history and handles hover is in viewer.js.

const CHART_HEIGHT = 200;
const CHART_MARGIN = { top: 10, right: 16, bottom: 24, left: 64 };
/// Time-axis steps to choose from, so ticks land on round clock times.
const CHART_TIME_STEPS_MS = [1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440]
  .map(minutes => minutes * 60 * 1000);

function markoutHorizonLabel(seconds) {
  return Number(seconds) === 0 ? "fill" : `${seconds}s`;
}

/// One `{t, v}` per point, `t` in ms; `v` is null where the value is unknown,
/// which breaks the line rather than joining across the gap.
function chartValues(points, valueOf) {
  return points.map(point => {
    const value = valueOf(point);
    return { t: Number(point.timestamp_ns) / 1e6, v: Number.isFinite(value) ? value : null };
  });
}

/// At most two values per bucket (its lowest and highest, in time order), so
/// a day of 5s points draws as fast as an hour's without hiding a spike.
function downsampleMinMax(values, buckets) {
  if (values.length <= buckets * 2) return values;
  const out = [];
  const size = values.length / buckets;
  for (let bucket = 0; bucket < buckets; bucket += 1) {
    const slice = values.slice(Math.floor(bucket * size), Math.floor((bucket + 1) * size));
    const known = slice.filter(value => value.v != null);
    if (known.length === 0) {
      if (slice.length > 0) out.push(slice[0]);
      continue;
    }
    let low = known[0];
    let high = known[0];
    for (const value of known) {
      if (value.v < low.v) low = value;
      if (value.v > high.v) high = value;
    }
    if (low === high) out.push(low);
    else out.push(...(low.t <= high.t ? [low, high] : [high, low]));
  }
  // Always end on the newest value, so the line reaches "now".
  const last = values[values.length - 1];
  if (out[out.length - 1] !== last) out.push(last);
  return out;
}

/// Round tick values covering `[min, max]`, about `count` of them.
function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [];
  if (min === max) {
    const pad = Math.abs(min) > 0 ? Math.abs(min) * 0.1 : 1;
    min -= pad;
    max += pad;
  }
  const raw = (max - min) / Math.max(1, count);
  const magnitude = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map(factor => factor * magnitude).find(candidate => candidate >= raw);
  const ticks = [];
  for (let value = Math.floor(min / step) * step; value <= max + step * 1e-9; value += step) {
    ticks.push(Math.abs(value) < step * 1e-9 ? 0 : value);
  }
  if (ticks[ticks.length - 1] < max) ticks.push(ticks[ticks.length - 1] + step);
  return ticks;
}

function timeTicks(t0, t1, maxTicks = 8) {
  const step = CHART_TIME_STEPS_MS.find(candidate => (t1 - t0) / candidate <= maxTicks)
    ?? CHART_TIME_STEPS_MS[CHART_TIME_STEPS_MS.length - 1];
  // Align to local clock times: offset by the zone so 10:00 lands on a tick.
  const offset = new Date(t0).getTimezoneOffset() * 60 * 1000;
  const ticks = [];
  for (let t = Math.ceil((t0 - offset) / step) * step + offset; t <= t1; t += step) ticks.push(t);
  return ticks;
}

function formatChartTime(ms) {
  const date = new Date(ms);
  const pad = value => String(value).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function formatChartValue(value) {
  if (!Number.isFinite(value)) return "";
  const digits = Math.abs(value) >= 100 ? 0 : 2;
  return value.toFixed(digits);
}

/// Enough decimals that neighbouring ticks never print the same.
function formatChartTick(value, step) {
  const digits = Math.min(6, Math.max(0, -Math.floor(Math.log10(step) + 1e-9)));
  return (Math.abs(value) < step / 2 ? 0 : value).toFixed(digits);
}

/// The plot's scales, kept on the SVG so hover can map a pointer back to time.
function chartScales(width, xDomain, yDomain) {
  const [t0, t1] = xDomain;
  const [y0, y1] = yDomain;
  const left = CHART_MARGIN.left;
  const right = width - CHART_MARGIN.right;
  const top = CHART_MARGIN.top;
  const bottom = CHART_HEIGHT - CHART_MARGIN.bottom;
  return {
    left, right, top, bottom,
    x: t => left + (t1 === t0 ? 0 : ((t - t0) / (t1 - t0)) * (right - left)),
    y: v => bottom - (y1 === y0 ? 0 : ((v - y0) / (y1 - y0)) * (bottom - top)),
  };
}

function linePath(values, scales) {
  let path = "";
  let drawing = false;
  for (const value of values) {
    if (value.v == null) {
      drawing = false;
      continue;
    }
    const x = scales.x(value.t).toFixed(1);
    const y = scales.y(value.v).toFixed(1);
    path += `${drawing ? "L" : "M"}${x},${y}`;
    drawing = true;
  }
  return path;
}

/// One line chart. `series` is `[{ key, className, values }]`, drawn in
/// order; every series shares the x domain so the two charts line up.
function renderLineChartSvg({ width, xDomain, chart, series, ariaLabel }) {
  // A loop, not `Math.min(...values)`: every value as a call argument
  // throws once there are more than an engine allows (~125k in V8).
  let low = 0;
  let high = 0;
  for (const line of series) {
    for (const value of line.values) {
      if (value.v == null) continue;
      if (value.v < low) low = value.v;
      if (value.v > high) high = value.v;
    }
  }
  const yTicks = niceTicks(low, high);
  const yDomain = [yTicks[0] ?? -1, yTicks[yTicks.length - 1] ?? 1];
  const scales = chartScales(width, xDomain, yDomain);
  const buckets = Math.max(50, Math.floor(scales.right - scales.left));
  const grid = yTicks.map(tick => {
    const y = scales.y(tick).toFixed(1);
    return `<line class="chart-grid${tick === 0 ? " chart-zero" : ""}" x1="${scales.left}" x2="${scales.right}" y1="${y}" y2="${y}"></line>
      <text class="chart-tick" x="${scales.left - 8}" y="${y}" text-anchor="end" dominant-baseline="middle">${formatChartTick(tick, yTicks[1] - yTicks[0])}</text>`;
  }).join("");
  const xAxis = timeTicks(...xDomain).map(tick => {
    const x = scales.x(tick).toFixed(1);
    return `<text class="chart-tick" x="${x}" y="${scales.bottom + 16}" text-anchor="middle">${formatChartTime(tick)}</text>`;
  }).join("");
  const lines = series.map(line =>
    `<path class="chart-line ${line.className}" d="${linePath(downsampleMinMax(line.values, buckets), scales)}"></path>`,
  ).join("");
  return `<svg class="chart-svg" data-chart="${chart}" width="${width}" height="${CHART_HEIGHT}" viewBox="0 0 ${width} ${CHART_HEIGHT}" role="img" aria-label="${ariaLabel}"
      data-left="${scales.left}" data-right="${scales.right}" data-t0="${xDomain[0]}" data-t1="${xDomain[1]}"
      data-y0="${yDomain[0]}" data-y1="${yDomain[1]}">
    ${grid}${xAxis}${lines}
    <g class="chart-hover"></g>
    <rect class="chart-hit" x="${scales.left}" y="${scales.top}" width="${Math.max(0, scales.right - scales.left)}" height="${scales.bottom - scales.top}"></rect>
  </svg>`;
}

/// The index of the point nearest `t` (ms) in time order, or -1.
function nearestPointIndex(points, t) {
  if (points.length === 0) return -1;
  let low = 0;
  let high = points.length - 1;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (Number(points[mid].timestamp_ns) / 1e6 < t) low = mid + 1;
    else high = mid;
  }
  if (low > 0) {
    const before = Number(points[low - 1].timestamp_ns) / 1e6;
    const after = Number(points[low].timestamp_ns) / 1e6;
    if (t - before < after - t) return low - 1;
  }
  return low;
}

/// The crosshair and dots for one chart at point `t`, `values` per series.
function renderChartHover(svg, t, values) {
  const left = Number(svg.dataset.left);
  const right = Number(svg.dataset.right);
  const scales = chartScales(
    Number(svg.getAttribute("width")),
    [Number(svg.dataset.t0), Number(svg.dataset.t1)],
    [Number(svg.dataset.y0), Number(svg.dataset.y1)],
  );
  const x = Math.min(right, Math.max(left, scales.x(t))).toFixed(1);
  const dots = values
    .filter(value => value.v != null)
    .map(value => `<circle class="chart-dot ${value.className}" cx="${x}" cy="${scales.y(value.v).toFixed(1)}" r="4"></circle>`)
    .join("");
  return `<line class="chart-crosshair" x1="${x}" x2="${x}" y1="${scales.top}" y2="${scales.bottom}"></line>${dots}`;
}
