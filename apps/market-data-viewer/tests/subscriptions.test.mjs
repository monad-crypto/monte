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
      applyStrategyLog() {}, loadLogHistory() {}, renderStatus() {},
    });
    vm.runInContext(source.slice(start, end), context);
    const sync = () => vm.runInContext("syncLadderSubscriptions()", context);
    sync();
    assert.equal(connections[0].url.searchParams.get("instruments"), "KURU.MONUSDC");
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
  });
}
