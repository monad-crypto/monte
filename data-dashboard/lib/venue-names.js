"use strict";

// Venue IDs renamed after data was recorded under the old name, as
// old -> new. Postgres rows and catalog paths keep the old name; the
// dashboard shows the current one. Mirrors RENAMED_VENUES in
// crates/core/src/lib.rs and src/algo_trading/market_data/venue_names.py.
const RENAMED_VENUES = { KURU: "KURU1" };
const PERSISTED_VENUES = Object.fromEntries(
  Object.entries(RENAMED_VENUES).map(([oldName, newName]) => [newName, oldName]));

function canonicalVenue(venue) {
  const upper = String(venue).toUpperCase();
  return RENAMED_VENUES[upper] || venue;
}

function canonicalInstrumentId(instrumentId) {
  const text = String(instrumentId);
  const dot = text.indexOf(".");
  if (dot < 0) return text;
  const venue = text.slice(0, dot);
  return RENAMED_VENUES[venue] ? `${RENAMED_VENUES[venue]}${text.slice(dot)}` : text;
}

// Every name `instrumentId` may be stored under: its current and old names.
function storedInstrumentIds(instrumentId) {
  const canonical = canonicalInstrumentId(instrumentId);
  const dot = canonical.indexOf(".");
  const old = dot < 0 ? undefined : PERSISTED_VENUES[canonical.slice(0, dot)];
  return old ? [canonical, `${old}${canonical.slice(dot)}`] : [canonical];
}

// Every name `venue` (upper case) may be stored under.
function storedVenues(venue) {
  const canonical = String(canonicalVenue(venue)).toUpperCase();
  const old = PERSISTED_VENUES[canonical];
  return old ? [canonical, old] : [canonical];
}

module.exports = {
  canonicalInstrumentId,
  canonicalVenue,
  storedInstrumentIds,
  storedVenues,
};
