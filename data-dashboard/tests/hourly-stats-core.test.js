"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");

const {
  buildHourlyStatsConfigFromEnv,
  loadHourlyStats,
  normalizeStatsRow,
  quoteTableName,
} = require("../lib/hourly-stats-core");

test("builds hourly stats config from environment", () => {
  const config = buildHourlyStatsConfigFromEnv({
    DATABASE_URL: "postgresql://user:secret@example/db",
    MARKET_STATS_TABLE: "analytics.hourly_market_stats",
  });

  assert.equal(config.databaseUrl, "postgresql://user:secret@example/db");
  assert.equal(config.tableName, '"analytics"."hourly_market_stats"');
});

test("rejects unsafe table names", () => {
  assert.equal(quoteTableName("hourly_market_stats"), '"hourly_market_stats"');
  assert.equal(quoteTableName("analytics.hourly_market_stats"), '"analytics"."hourly_market_stats"');
  assert.throws(() => quoteTableName("hourly-market-stats"), /TABLE or SCHEMA\.TABLE/);
  assert.throws(() => quoteTableName("too.many.parts"), /TABLE or SCHEMA\.TABLE/);
});

test("loads instruments, dates, and selected hourly rows", async () => {
  const calls = [];
  async function query(sql, params = []) {
    calls.push({ sql, params });
    if (sql.includes("SELECT DISTINCT instrument")) {
      return [{ instrument: "COINBASE.MONUSD" }, { instrument: "KURU1.MONUSDC" }];
    }
    if (sql.includes("SELECT DISTINCT to_char")) {
      assert.deepEqual(params, [["KURU1.MONUSDC", "KURU.MONUSDC"]]);
      return [{ date: "2026-06-21" }, { date: "2026-06-20" }];
    }
    if (sql.includes("SELECT") && sql.includes("trade_count")) {
      assert.deepEqual(params, [["KURU1.MONUSDC", "KURU.MONUSDC"], "2026-06-20", "2026-06-20"]);
      return [
        {
          instrument: "KURU1.MONUSDC",
          date: "2026-06-20",
          hour: "0",
          trade_count: "12",
          base_volume: "100.5",
          notional: "2.25",
          buy_notional: "1.25",
          sell_notional: "1",
          avg_bbo_spread_bps: "10",
          spread_bps_100: "11.1",
          spread_bps_1000: "12.2",
          spread_bps_10000: "13.3",
          spread_bps_25000: "13.3",
          spread_bps_50000: "13.3",
          spread_bps_100000: "14.4",
          start_price: "0.021",
          min_trade_price: "0.02",
          max_trade_price: "0.03",
          packet_count: "400",
          update_count: "800",
        },
      ];
    }
    throw new Error(`unexpected query: ${sql}`);
  }

  const result = await loadHourlyStats({
    query,
    tableName: '"hourly_market_stats"',
    requestedInstrument: "KURU1.MONUSDC",
    requestedDate: "2026-06-20",
  });

  assert.deepEqual(result.instruments, ["COINBASE.MONUSD", "KURU1.CBBTCUSDC", "KURU1.MONUSDC", "KURU1.WETHUSDC", "KURU1.XAUT0USDC"]);
  assert.deepEqual(result.dates, ["2026-06-21", "2026-06-20"]);
  assert.equal(result.selected_instrument, "KURU1.MONUSDC");
  assert.equal(result.selected_date, "2026-06-20");
  assert.equal(result.rows.length, 1);
  assert.equal(result.rows[0].trade_count, 12);
  assert.equal(result.rows[0].avg_bbo_spread_bps, 10);
  assert.equal(result.rows[0].spread_bps_100, 11.1);
  assert.equal(result.rows[0].spread_bps_1000, 12.2);
  assert.equal(result.rows[0].spread_bps_10000, 13.3);
  assert.equal(result.rows[0].spread_bps_25000, 13.3);
  assert.equal(result.rows[0].spread_bps_50000, 13.3);
  assert.equal(result.rows[0].spread_bps_100000, 14.4);
  assert.equal(calls.length, 3);
});

test("falls back from yesterday to the latest earlier day with data", async () => {
  async function query(sql) {
    if (sql.includes("SELECT DISTINCT instrument")) {
      return [{ instrument: "COINBASE.MONUSD" }];
    }
    if (sql.includes("SELECT DISTINCT to_char")) {
      return [{ date: "2026-06-22" }];
    }
    return [];
  }

  const result = await loadHourlyStats({
    query,
    tableName: '"hourly_market_stats"',
    requestedInstrument: "MISSING",
    now: new Date("2026-06-24T00:30:00Z"),
  });

  assert.equal(result.selected_instrument, "COINBASE.MONUSD");
  assert.equal(result.selected_start, "2026-06-22");
  assert.equal(result.selected_end, "2026-06-22");
  assert.equal(result.fallback_date, "2026-06-22");
  assert.equal(result.row_count, 0);
});

test("returns an empty payload when the stats table does not exist yet", async () => {
  async function query() {
    const error = new Error('relation "hourly_market_stats" does not exist');
    error.code = "42P01";
    throw error;
  }

  const result = await loadHourlyStats({
    query,
    tableName: '"hourly_market_stats"',
  });

  assert.deepEqual(result.instruments, ["KURU1.CBBTCUSDC", "KURU1.MONUSDC", "KURU1.WETHUSDC", "KURU1.XAUT0USDC"]);
  assert.deepEqual(result.rows, []);
  assert.equal(result.row_count, 0);
  assert.deepEqual(result.warnings, ["hourly_market_stats does not exist yet"]);
});

test("normalizes nullable numeric fields", () => {
  const row = normalizeStatsRow({
    instrument: "KURU1.MONUSDC",
    date: new Date("2026-06-21T00:00:00Z"),
    hour: "3",
    trade_count: "4",
    base_volume: "5.5",
    notional: "6.5",
    buy_notional: "4",
    sell_notional: "2.5",
    avg_bbo_spread_bps: null,
    spread_bps_100: "",
    spread_bps_1000: "",
    spread_bps_10000: "",
    spread_bps_25000: "",
    spread_bps_50000: "",
    spread_bps_100000: "",
    start_price: "",
    min_trade_price: "0.02",
    max_trade_price: "0.03",
    packet_count: "7",
    update_count: "8",
  });

  assert.equal(row.date, "2026-06-21");
  assert.equal(row.hour, 3);
  assert.equal(row.avg_bbo_spread_bps, null);
  assert.equal(row.spread_bps_100, null);
  assert.equal(row.spread_bps_1000, null);
  assert.equal(row.spread_bps_10000, null);
  assert.equal(row.spread_bps_25000, null);
  assert.equal(row.spread_bps_50000, null);
  assert.equal(row.spread_bps_100000, null);
  assert.equal(row.start_price, null);
  assert.equal(row.packet_count, 7);
});


test("loads an inclusive range in date and hour order without falling back to available dates", async () => {
  const result = await loadHourlyStats({
    requestedStart: "2026-06-19", requestedEnd: "2026-06-21",
    query: async (sql, params) => {
      if (sql.includes("SELECT DISTINCT instrument")) return [{ instrument: "KURU1.MONUSDC" }];
      if (sql.includes("SELECT DISTINCT to_char")) return [{ date: "2026-06-20" }];
      assert.match(sql, /date >= \$2::date AND date <= \$3::date/);
      assert.match(sql, /ORDER BY date, hour/);
      assert.deepEqual(params, [["KURU1.MONUSDC", "KURU.MONUSDC"], "2026-06-19", "2026-06-21"]);
      return [{ instrument: "KURU1.MONUSDC", date: "2026-06-20", hour: 23 }];
    },
  });
  assert.equal(result.selected_start, "2026-06-19");
  assert.equal(result.selected_end, "2026-06-21");
  assert.equal(result.rows[0].hour, 23);
});

test("rejects invalid, reversed and future date ranges before querying", async () => {
  for (const [start, end] of [["2026-02-30", "2026-03-01"], ["bad", "2026-03-01"], ["2026-06-21", "2026-06-20"], ["2026-06-21", "2026-06-25"]]) {
    await assert.rejects(loadHourlyStats({
      requestedStart: start, requestedEnd: end, now: new Date("2026-06-24T12:00:00Z"),
      query: async () => { assert.fail("must not query invalid range"); },
    }), { statusCode: 400 });
  }
});


test("uses yesterday when populated and never falls forward into later data", async () => {
  for (const dates of [["2026-06-24", "2026-06-23", "2026-06-21"], ["2026-06-24"]]) {
    const result = await loadHourlyStats({
      now: new Date("2026-06-24T00:30:00Z"),
      query: async (sql, params) => {
        if (sql.includes("SELECT DISTINCT instrument")) return [{ instrument: "KURU1.MONUSDC" }];
        if (sql.includes("SELECT DISTINCT to_char")) return dates.map(date => ({ date }));
        assert.deepEqual(params, [["KURU1.MONUSDC", "KURU.MONUSDC"], "2026-06-23", "2026-06-23"]);
        return [];
      },
    });
    assert.equal(result.selected_start, "2026-06-23");
    assert.equal(result.selected_end, "2026-06-23");
    assert.equal(result.fallback_date, "");
  }
});

test("an empty requested range falls back to the latest day at or before its end", async () => {
  const result = await loadHourlyStats({
    requestedStart: "2026-06-19", requestedEnd: "2026-06-21",
    query: async (sql, params) => {
      if (sql.includes("SELECT DISTINCT instrument")) return [{ instrument: "KURU1.MONUSDC" }];
      if (sql.includes("SELECT DISTINCT to_char")) return [{ date: "2026-06-25" }, { date: "2026-06-18" }];
      assert.deepEqual(params, [["KURU1.MONUSDC", "KURU.MONUSDC"], "2026-06-18", "2026-06-18"]);
      return [{ instrument: "KURU1.MONUSDC", date: "2026-06-18", hour: 12 }];
    },
  });
  assert.equal(result.fallback_date, "2026-06-18");
  assert.equal(result.rows.length, 1);
});


test("new Kuru markets remain selectable before their first stats rows", async () => {
  for (const instrument of ["KURU1.CBBTCUSDC", "KURU1.WETHUSDC", "KURU1.XAUT0USDC"]) {
    const result = await loadHourlyStats({
      requestedInstrument: instrument,
      query: async (sql, params) => {
        if (sql.includes("SELECT DISTINCT instrument")) return [{ instrument: "KURU1.MONUSDC" }];
        assert.deepEqual(params[0], [instrument, instrument.replace("KURU1.", "KURU.")]);
        return [];
      },
    });
    assert.equal(result.selected_instrument, instrument);
    assert.equal(result.row_count, 0);
    assert.ok(result.instruments.includes(instrument));
  }
});


test("requires the shared dashboard URL without platform fallbacks", () => {
  assert.throws(() => buildHourlyStatsConfigFromEnv({
    MARKET_STATS_DATABASE_URL: "postgresql://platform",
    POSTGRES_URL: "postgresql://platform",
  }), /DATABASE_URL/);
});

test("a link naming the old KURU venue selects its KURU1 instrument and reads rows stored under either name", async () => {
  const seen = [];
  const result = await loadHourlyStats({
    query: async (sql, params) => {
      seen.push(params);
      if (/DISTINCT instrument/.test(sql)) return [{ instrument: "KURU.MONUSDC" }];
      if (/DISTINCT to_char/.test(sql)) return [{ date: "2026-06-20" }];
      return [{ instrument: "KURU.MONUSDC", date: "2026-06-20", hour: 0 }];
    },
    requestedInstrument: "KURU.MONUSDC",
    requestedDate: "2026-06-20",
    now: new Date("2026-06-22T00:00:00Z"),
  });
  assert.equal(result.selected_instrument, "KURU1.MONUSDC");
  assert.ok(result.instruments.includes("KURU1.MONUSDC"));
  assert.ok(!result.instruments.includes("KURU.MONUSDC"));
  assert.deepEqual(seen[1][0], ["KURU1.MONUSDC", "KURU.MONUSDC"]);
  assert.equal(result.rows[0].instrument, "KURU1.MONUSDC");
});
