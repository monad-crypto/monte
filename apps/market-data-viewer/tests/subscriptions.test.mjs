import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

// Exercise the subscription code in both shipped pages with an EventSource
// stand-in. The surrounding page rendering does not take part in this protocol.
for (const path of ["../main.js", "../../../crates/market_data_viewer/src/ui/viewer.js"]) {
  test(`${path}: selection controls the event connection`, () => {
    const source = readFileSync(new URL(path, import.meta.url), "utf8");
    const start = source.indexOf("let events;");
    const end = source.indexOf("\nsyncLadderSubscriptions();", start);
    const connections = [];
    const ladders = new Set(["KURU.MONUSDC"]);
    const books = new Map();
    let received;
    const context = vm.createContext({
      ladders, books, withCredentials: true,
      backendPath: path => `https://viewer.example${path}`,
      EventSource: class {
        constructor(url, options) {
          this.url = new URL(url, "https://local.example");
          this.options = options;
          this.handlers = new Map();
          connections.push(this);
        }
        close() { this.closed = true; }
        addEventListener(name, callback) { this.handlers.set(name, callback); }
      },
      applySnapshot: value => { received = value; },
      applyDelta: value => { received = { delta: value }; },
      applyStrategyLog() {}, loadLogHistory() {}, renderStatus() {},
    });
    vm.runInContext(source.slice(start, end), context);
    const sync = () => vm.runInContext("syncLadderSubscriptions()", context);
    sync();
    assert.equal(connections[0].url.searchParams.get("instruments"), "KURU.MONUSDC");
    assert.equal(connections[0].url.searchParams.get("deltas"), "1");
    sync();
    assert.equal(connections.length, 1);
    ladders.add("COINBASE.BTCUSD");
    sync();
    assert.equal(connections[0].closed, true);
    assert.equal(connections[1].url.searchParams.get("instruments"), "COINBASE.BTCUSD,KURU.MONUSDC");
    ladders.delete("KURU.MONUSDC");
    ladders.add("KURU.MONUSDC");
    sync();
    assert.equal(connections.length, 2, "reordering does not reconnect");
    books.set("KURU.MONUSDC", { valid: true });
    ladders.clear();
    sync();
    assert.equal(connections[2].url.searchParams.get("instruments"), "");
    assert.equal(books.size, 0);
    assert.equal(connections[1].closed, true);
    connections[2].handlers.get("snapshot")({ data: '{"books":[]}' });
    assert.equal(received.books.length, 0);
    connections[2].handlers.get("delta")({ data: '{"removed_books":["KURU.MONUSDC"]}' });
    assert.deepEqual([...received.delta.removed_books], ["KURU.MONUSDC"]);
  });

  test(`${path}: a delta merges into the state the snapshot built`, () => {
    const source = readFileSync(new URL(path, import.meta.url), "utf8");
    const start = source.indexOf("function applySnapshot(");
    const end = source.indexOf("\nfunction render()", start);
    const books = new Map();
    const feeds = new Map();
    const strategies = new Map();
    let renders = 0;
    const context = vm.createContext({
      books, feeds, strategies, ladders: new Set(),
      els: { levelsInput: {} }, maxLevelsIsUserSet: true, serverBookDepth: 50,
      latestStatus: {}, viewerClockOffsetMs: 0,
      parseMaxLevels: Number, urlHasParam: () => false, syncUrlParams() {},
      strategyInstruments: () => [], syncStrategyDraft() {},
      render: () => { renders += 1; },
    });
    vm.runInContext(source.slice(start, end), context);
    const book = (instrument, bid) => ({ instrument, bids: [{ price: bid, quantity: 1 }], asks: [] });
    context.applySnapshot({
      book_depth: 50,
      status: { connection: "connected", message: "snapshot" },
      books: [book("KURU.MONUSDC", 0.03), book("COINBASE.BTCUSD", 100)],
      strategies: [{ strategy_id: "Strategy:a", session_id: "s", sequence: 1 }],
    });
    // Only the changed book and a newer strategy status arrive.
    context.applyDelta({
      books: [book("KURU.MONUSDC", 0.031)],
      strategies: [{ strategy_id: "Strategy:a", session_id: "s", sequence: 2 }],
    });
    assert.equal(books.get("KURU.MONUSDC").bids[0].price, 0.031);
    assert.equal(books.get("COINBASE.BTCUSD").bids[0].price, 100, "unchanged books stay");
    assert.equal(vm.runInContext("latestStatus.message", context), "snapshot", "status stays without one");
    if (path.endsWith("viewer.js")) assert.equal(strategies.get("Strategy:a").sequence, 2);
    context.applyDelta({ removed_books: ["COINBASE.BTCUSD"], status: { connection: "connected", message: "delta" } });
    assert.deepEqual([...books.keys()], ["KURU.MONUSDC"]);
    assert.equal(vm.runInContext("latestStatus.message", context), "delta");
    // A new snapshot, as after a reconnect, replaces the books outright.
    context.applySnapshot({ books: [book("COINBASE.BTCUSD", 102)] });
    assert.deepEqual([...books.keys()], ["COINBASE.BTCUSD"]);
    assert.equal(renders, 4);
  });
}
