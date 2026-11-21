const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({});
vm.runInContext(fs.readFileSync(require.resolve('../stats-table.js'), 'utf8'), context);
const aggregate = rows => JSON.parse(JSON.stringify(context.dailyStatsRows(rows)));
const spreads = ['avg_bbo_spread_bps', ...[100, 1000, 10000, 25000, 50000, 100000].map(n => `spread_bps_${n}`)];
const sums = ['trade_count', 'base_volume', 'notional', 'buy_notional', 'sell_notional', 'packet_count', 'update_count'];
function row(hour, value, date = '2026-09-20') {
  return { instrument: 'KURU1.MONUSDC', date, hour, start_price: 100 + hour,
    min_trade_price: 90 - hour, max_trade_price: 110 + hour,
    ...Object.fromEntries([...spreads, ...sums].map(field => [field, value])) };
}

test('days use chronological first price, extrema, medians and sums without mutating input', () => {
  const rows = [row(20, 100), row(2, 2), row(5, 4), row(3, 10)];
  const before = structuredClone(rows);
  const [day] = aggregate(rows);
  assert.equal(day.start_price, 102);
  assert.equal(day.min_trade_price, 70);
  assert.equal(day.max_trade_price, 130);
  for (const field of spreads) assert.equal(day[field], 7);
  for (const field of sums) assert.equal(day[field], 116);
  assert.equal(day.hour, undefined);
  assert.deepEqual(rows, before);
});

test('missing spread/price values are ignored, zero is retained, and first missing start stays missing', () => {
  const rows = [row(0, null), row(1, 0), row(2, 5), row(3, 100)];
  Object.assign(rows[0], { start_price: null, min_trade_price: null, max_trade_price: null });
  const [day] = aggregate(rows);
  for (const field of spreads) assert.equal(day[field], 5);
  assert.equal(day.start_price, null);
  assert.equal(day.min_trade_price, 87);
  assert.equal(day.max_trade_price, 113);
  const [missing] = aggregate([rows[0]]);
  for (const field of [...spreads, 'min_trade_price', 'max_trade_price']) assert.equal(missing[field], null);
  for (const field of sums) assert.equal(missing[field], 0);
});

test('groups by UTC date and instrument, sorts days, and handles empty input', () => {
  assert.deepEqual(aggregate([]), []);
  const rows = [row(0, 3, '2026-09-21'), row(23, 1), row(0, 2),
    { ...row(0, 7), instrument: 'OTHER' }];
  const days = aggregate(rows);
  assert.deepEqual(days.map(day => [day.date, day.instrument, day.trade_count]), [
    ['2026-09-20', 'KURU1.MONUSDC', 3], ['2026-09-20', 'OTHER', 7], ['2026-09-21', 'KURU1.MONUSDC', 3],
  ]);
});
