from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Mapping, Sequence

from algo_trading.signals import Signal

from .actors import Actor
from .projectors import GlobalPositionProjector

JsonObject = dict[str, Any]
PnlMarkSignal = Signal | str | Mapping[str, Signal | str]


@dataclass(frozen=True)
class Strategy:
    actors: Sequence[Actor]
    pnl_monitor_params: Mapping[str, int | float]
    starting_position: int | float = 0
    max_short_position: int | float | None = None
    feeds: Sequence[Mapping[str, Any]] | None = None
    #: What each feed does with its market data, keyed by instrument, e.g.
    #: ``{"COINBASE.ETHUSD": {"max_book_depth_bps": 200}}``. Instruments left
    #: out take the defaults.
    feed_settings: Mapping[str, Mapping[str, Any]] | None = None
    pnl_mark_signal: PnlMarkSignal | None = None
    starting_positions: Mapping[str, int | float] | None = None
    global_position_projectors: Sequence[GlobalPositionProjector] | None = None

    def to_dict(self) -> JsonObject:
        signal_objects = self._signal_closure()
        projector_objects = self._global_position_projector_closure()
        payload: JsonObject = {
            "actors": [actor.to_json() for actor in self.actors],
            "signals": [signal.to_json() for signal in signal_objects],
            "feeds": (
                list(self.feeds)
                if self.feeds is not None
                else self._infer_feeds(signal_objects)
            ),
            "starting_position": self.starting_position,
            "pnl_monitor_params": dict(self.pnl_monitor_params),
        }
        if self.feed_settings:
            payload["feed_settings"] = {
                instrument: dict(settings)
                for instrument, settings in self.feed_settings.items()
            }
        if projector_objects:
            payload["global_position_projectors"] = [
                projector.to_json() for projector in projector_objects
            ]
        if self.starting_positions is not None:
            payload["starting_positions"] = dict(self.starting_positions)
        if self.max_short_position is not None:
            payload["max_short_position"] = self.max_short_position
        if self.pnl_mark_signal is not None:
            payload["pnl_mark_signal"] = _pnl_mark_signal_to_json(self.pnl_mark_signal)
        return payload

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    def _signal_closure(self) -> list[Signal]:
        signals: dict[str, Signal] = {}
        for actor in self.actors:
            for signal in actor.signal_closure():
                signals.setdefault(signal.id, signal)
        for signal in _pnl_mark_signal_objects(self.pnl_mark_signal):
            for dependency in signal.closure():
                signals.setdefault(dependency.id, dependency)
        return list(signals.values())

    def _global_position_projector_closure(self) -> list[GlobalPositionProjector]:
        projectors: dict[str, GlobalPositionProjector] = {}
        if self.global_position_projectors is not None:
            for projector in self.global_position_projectors:
                projectors.setdefault(projector.id, projector)
        for actor in self.actors:
            for projector in actor.projector_closure():
                projectors.setdefault(projector.id, projector)
        return list(projectors.values())

    def _infer_feeds(self, signals: Sequence[Signal]) -> list[JsonObject]:
        instruments = {actor.instrument for actor in self.actors}
        for signal in signals:
            instruments.update(signal.required_instruments)
        return [{"instrument": instrument} for instrument in sorted(instruments)]




def _pnl_mark_signal_to_json(pnl_mark_signal: PnlMarkSignal) -> str | JsonObject:
    if isinstance(pnl_mark_signal, Signal):
        return pnl_mark_signal.id
    if isinstance(pnl_mark_signal, Mapping):
        return {
            instrument: value.id if isinstance(value, Signal) else value
            for instrument, value in pnl_mark_signal.items()
        }
    return pnl_mark_signal


def _pnl_mark_signal_objects(
    pnl_mark_signal: PnlMarkSignal | None,
) -> list[Signal]:
    if isinstance(pnl_mark_signal, Signal):
        return [pnl_mark_signal]
    if isinstance(pnl_mark_signal, Mapping):
        return [value for value in pnl_mark_signal.values() if isinstance(value, Signal)]
    return []


@dataclass(frozen=True)
class StrategyRun:
    strategy: Strategy
    start_ts: int | str
    end_ts: int | str
    init_ts: int | str | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy": self.strategy.to_dict(),
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
        }
        if self.init_ts is not None:
            payload["init_ts"] = self.init_ts
        return payload

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)
