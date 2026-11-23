from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from .signal import Signal, _find_instruments, _readable_value


def _readable_ref(value: Any) -> str:
    if isinstance(value, Signal):
        if value.name == "Constant" and "value" in value.params:
            return _readable_value(value.params["value"])
        if value.name == "TimeClock":
            return value.readable_str()
        return value.name
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return "[" + ", ".join(_readable_ref(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{key}: {_readable_ref(item)}" for key, item in value.items()
        )
        return f"{{{items}}}"
    return _readable_value(value)


def _compact_readable_ref(value: Any) -> str:
    if isinstance(value, Signal):
        return value._compact_readable_str()
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return "[" + ", ".join(_compact_readable_ref(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{key}: {_compact_readable_ref(item)}" for key, item in value.items()
        )
        return f"{{{items}}}"
    return _readable_value(value)


def _prefixed_lines(
    text: str,
    first_prefix: str,
    rest_prefix: str | None = None,
) -> list[str]:
    lines = text.splitlines()
    if not lines:
        return []
    rest_prefix = first_prefix if rest_prefix is None else rest_prefix
    return [first_prefix + lines[0], *(rest_prefix + line for line in lines[1:])]


def _readable_weight(value: int | float) -> str:
    sign = "-" if value < 0 else "+"
    magnitude = abs(float(value))
    if magnitude and magnitude < 0.000001:
        label = f"{magnitude:.6g}"
    else:
        label = f"{magnitude:.6f}".rstrip("0").rstrip(".")
    return f"{sign}{label}"


@dataclass(frozen=True)
class Accumulator(Signal):
    """Accumulate input values, snapshot on a signal, and optionally reset."""

    def __init__(
        self,
        input_signal: Signal | Mapping[str, Any],
        snap_signal: Signal | Mapping[str, Any],
        reset_signal: Signal | Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(
            name="Accumulator",
            params={
                "input_signal": input_signal,
                "snap_signal": snap_signal,
                "reset_signal": reset_signal,
            },
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    @property
    def snap_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["snap_signal"]

    @property
    def reset_signal(self) -> Signal | Mapping[str, Any] | None:
        return self.params["reset_signal"]

    def _readable_str(self) -> str:
        label = (
            "Accumulator("
            f"input={_readable_ref(self.input_signal)}, "
            f"snap={_readable_ref(self.snap_signal)}"
        )
        if self.reset_signal is not None:
            label += f", reset={_readable_ref(self.reset_signal)}"
        return f"{label})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


AGGREGATE_MODES = ("sum", "delta", "min", "max", "mean", "first", "last", "count")


@dataclass(frozen=True)
class Aggregate(Signal):
    """Aggregate an input's samples over a run, from ``start_ns`` on.

    Samples at every end of packet, or each time ``sample_signal`` turns
    nonzero (as a ``TimeClock`` does on each tick). Invalid samples are
    skipped. ``delta`` sums the input's change between samples, which turns a
    running count such as ``MarketDataCounter`` into the window's increase.
    """

    def __init__(
        self,
        input_signal: Signal | Mapping[str, Any],
        mode: str,
        sample_signal: Signal | Mapping[str, Any] | None = None,
        start_ns: int | None = None,
    ) -> None:
        if mode not in AGGREGATE_MODES:
            raise ValueError("mode must be one of " + ", ".join(AGGREGATE_MODES))
        if start_ns is not None and (
            isinstance(start_ns, bool) or not isinstance(start_ns, int) or start_ns < 0
        ):
            raise ValueError("start_ns must be a non-negative integer or None")
        super().__init__(
            name="Aggregate",
            params={
                "input_signal": input_signal,
                "mode": mode,
                "sample_signal": sample_signal,
                "start_ns": start_ns,
            },
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    @property
    def mode(self) -> str:
        return str(self.params["mode"])

    @property
    def sample_signal(self) -> Signal | Mapping[str, Any] | None:
        return self.params["sample_signal"]

    @property
    def start_ns(self) -> int | None:
        return self.params["start_ns"]

    def _readable_str(self) -> str:
        label = f"Aggregate({self.mode}, input={_readable_ref(self.input_signal)}"
        if self.sample_signal is not None:
            label += f", sample={_readable_ref(self.sample_signal)}"
        if self.start_ns is not None:
            label += f", start_ns={self.start_ns}"
        return f"{label})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class Hold(Signal):
    """Hold the latest input value when an update signal permits a refresh."""

    def __init__(
        self,
        input_signal: Signal | Mapping[str, Any],
        update_signal: Signal | Mapping[str, Any],
    ) -> None:
        super().__init__(
            name="Hold",
            params={
                "input_signal": input_signal,
                "update_signal": update_signal,
            },
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    @property
    def update_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["update_signal"]

    def _readable_str(self) -> str:
        return (
            "Hold("
            f"input={_readable_ref(self.input_signal)}, "
            f"update={_readable_ref(self.update_signal)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class PreviousPacket(Signal):
    """Emit the input signal's value from the previous packet."""

    def __init__(self, input_signal: Signal | Mapping[str, Any]) -> None:
        super().__init__(
            name="PreviousPacket",
            params={"input_signal": input_signal},
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    def _readable_str(self) -> str:
        return f"PreviousPacket(input={_readable_ref(self.input_signal)})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class Constant(Signal):
    """Numeric constant signal used inside signal graphs."""

    def __init__(self, value: int | float) -> None:
        super().__init__(name="Constant", params={"value": value})

    @property
    def value(self) -> int | float:
        return self.params["value"]

    def _readable_str(self) -> str:
        return f"Constant({self.value})"

    def _compact_readable_str(self) -> str:
        return _readable_value(self.value)

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Invalid(Signal):
    """Signal that is always invalid."""

    def __init__(self) -> None:
        super().__init__(name="Invalid")

    def _readable_str(self) -> str:
        return "Invalid()"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class TimeClock(Signal):
    """Time-based clock signal that ticks at a fixed second interval."""

    def __init__(self, interval_seconds: int | float) -> None:
        super().__init__(
            name="TimeClock",
            params={"interval_seconds": interval_seconds},
        )

    @property
    def interval_seconds(self) -> int | float:
        return self.params["interval_seconds"]

    def _readable_str(self) -> str:
        return f"TimeClock({self.interval_seconds}s)"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Now(Signal):
    """Timestamp in integer nanoseconds of the packet or clock event being applied."""

    def __init__(self) -> None:
        super().__init__(name="Now")

    def _readable_str(self) -> str:
        return "Now()"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Cond(Signal):
    """Select between two signals based on a condition signal."""

    def __init__(
        self,
        condition: Signal | Mapping[str, Any],
        signal_if_true: Signal | Mapping[str, Any],
        signal_if_false: Signal | Mapping[str, Any],
    ) -> None:
        super().__init__(
            name="Cond",
            params={
                "condition": condition,
                "signal_if_true": signal_if_true,
                "signal_if_false": signal_if_false,
            },
        )

    @property
    def condition(self) -> Signal:
        return self.params["condition"]

    @property
    def signal_if_true(self) -> Signal:
        return self.params["signal_if_true"]

    @property
    def signal_if_false(self) -> Signal:
        return self.params["signal_if_false"]

    def _readable_str(self) -> str:
        return (
            "Cond("
            f"condition={_readable_ref(self.condition)}, "
            f"true={_readable_ref(self.signal_if_true)}, "
            f"false={_readable_ref(self.signal_if_false)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return (
            self.condition.required_instruments
            | self.signal_if_true.required_instruments
            | self.signal_if_false.required_instruments
        )


@dataclass(frozen=True)
class Expression(Signal):
    """Evaluate an expression over positional child signals."""

    def __init__(
        self,
        expression: str,
        signals: Sequence[Signal | Mapping[str, Any]],
    ) -> None:
        super().__init__(
            name="Expression",
            params={"expression": expression, "signals": list(signals)},
        )

    @property
    def expression(self) -> str:
        return str(self.params["expression"])

    @property
    def signals(self) -> list[Signal]:
        return self.params["signals"]

    def _readable_str(self) -> str:
        return f"Expression({self.expression})"

    def _expanded_readable_str(
        self,
        label: str,
        expanded_dependencies: list[tuple[str, list[str]]],
    ) -> str | None:
        refs = [_compact_readable_ref(signal) for signal in self.signals]
        if (
            self.expression != "s0+s1"
            or len(refs) != 2
            or all("\n" not in ref for ref in refs)
        ):
            return None
        dependency_lines = dict(expanded_dependencies)
        refs = [
            "\n".join(dependency_lines.get(f"s{index}", [ref]))
            if "\n" in ref
            else ref
            for index, ref in enumerate(refs)
        ]
        lines = ["Expression("]
        lines.extend(_prefixed_lines(refs[0], "  "))
        lines.extend(_prefixed_lines(refs[1], "  + ", "    "))
        lines.append(")")
        return "\n".join(lines)

    def _compact_readable_str(self) -> str:
        if len(self.signals) == 1:
            return (
                f"Expression({self.expression}, "
                f"s0={_compact_readable_ref(self.signals[0])})"
            )
        return self._readable_str()

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in self.signals])


@dataclass(frozen=True)
class EMA(Signal):
    """Exponential moving average driven by an explicit clock signal."""

    def __init__(
        self,
        input: Signal | Mapping[str, Any],
        clock: Signal | Mapping[str, Any],
        length: Signal | Mapping[str, Any],
    ) -> None:
        super().__init__(
            name="EMA",
            params={"input": input, "clock": clock, "length": length},
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    def _readable_str(self) -> str:
        return (
            "EMA("
            f"input={_readable_ref(self.input)}, "
            f"length={_readable_ref(self.length)}, "
            f"clock={_readable_ref(self.clock)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in [self.input, self.clock, self.length]])


@dataclass(frozen=True)
class WeightedEMA(Signal):
    """Weighted exponential moving average over an input signal."""

    def __init__(
        self,
        input: Signal | Mapping[str, Any],
        weight: Signal | Mapping[str, Any],
        clock: Signal | Mapping[str, Any],
        length: Signal | Mapping[str, Any],
    ) -> None:
        super().__init__(
            name="WeightedEMA",
            params={
                "input": input,
                "weight": weight,
                "clock": clock,
                "length": length,
            },
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def weight(self) -> Signal:
        return self.params["weight"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    def _readable_str(self) -> str:
        return (
            "WeightedEMA("
            f"input={_readable_ref(self.input)}, "
            f"weight={_readable_ref(self.weight)}, "
            f"length={_readable_ref(self.length)}, "
            f"clock={_readable_ref(self.clock)}"
            ")"
        )

    def _compact_readable_str(self) -> str:
        return (
            "WeightedEMA("
            f"input={_compact_readable_ref(self.input)}, "
            f"weight={_compact_readable_ref(self.weight)}, "
            f"length={_compact_readable_ref(self.length)}, "
            f"clock={_compact_readable_ref(self.clock)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(
            *[
                signal.required_instruments
                for signal in [self.input, self.weight, self.clock, self.length]
            ]
        )


_BOLLINGER_BAND_OUTPUTS = ("middle", "upper", "lower", "percent_b")


@dataclass(frozen=True)
class BollingerBand(Signal):
    """One output of exponentially weighted Bollinger bands on an explicit clock.

    Samples ``input`` exactly when ``EMA(input, clock, length)`` would, so
    ``output="middle"`` equals that EMA. ``upper`` and ``lower`` are the middle
    plus and minus ``num_std`` exponentially weighted standard deviations, and
    ``percent_b`` places the last sampled input within the band (0 at
    ``lower``, 1 at ``upper``).
    """

    def __init__(
        self,
        input: Signal | Mapping[str, Any],
        clock: Signal | Mapping[str, Any],
        length: Signal | Mapping[str, Any],
        num_std: Signal | Mapping[str, Any],
        output: str,
    ) -> None:
        if output not in _BOLLINGER_BAND_OUTPUTS:
            raise ValueError(
                "output must be 'middle', 'upper', 'lower', or 'percent_b'"
            )
        super().__init__(
            name="BollingerBand",
            params={
                "input": input,
                "clock": clock,
                "length": length,
                "num_std": num_std,
                "output": output,
            },
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    @property
    def num_std(self) -> Signal:
        return self.params["num_std"]

    @property
    def output(self) -> str:
        return str(self.params["output"])

    def _readable_str(self) -> str:
        return (
            f"BollingerBand.{self.output}("
            f"input={_readable_ref(self.input)}, "
            f"length={_readable_ref(self.length)}, "
            f"num_std={_readable_ref(self.num_std)}, "
            f"clock={_readable_ref(self.clock)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(
            *[
                signal.required_instruments
                for signal in [self.input, self.clock, self.length, self.num_std]
            ]
        )


@dataclass(frozen=True)
class VolumeClockedEMA(Signal):
    """Exponential moving average whose decay advances by observed volume.

    By default the first input seeds the average. With `bias_corrected`, the
    average starts from zero and is divided by the weight it has accumulated,
    so the first input counts only for its own volume.
    """

    def __init__(
        self,
        input: Signal | Mapping[str, Any],
        weight: Signal | Mapping[str, Any],
        half_life: Signal | Mapping[str, Any],
        bias_corrected: bool = False,
    ) -> None:
        if not isinstance(bias_corrected, bool):
            raise ValueError("bias_corrected must be a bool")
        params = {
            "input": input,
            "weight": weight,
            "half_life": half_life,
        }
        # Omitted when False so existing signal ids are unchanged.
        if bias_corrected:
            params["bias_corrected"] = True
        super().__init__(name="VolumeClockedEMA", params=params)

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def weight(self) -> Signal:
        return self.params["weight"]

    @property
    def half_life(self) -> Signal:
        return self.params["half_life"]

    @property
    def bias_corrected(self) -> bool:
        return bool(self.params.get("bias_corrected", False))

    def _readable_str(self) -> str:
        suffix = ", bias_corrected=True" if self.bias_corrected else ""
        return (
            "VolumeClockedEMA("
            f"input={_readable_ref(self.input)}, "
            f"weight={_readable_ref(self.weight)}, "
            f"half_life={_readable_ref(self.half_life)}{suffix}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(
            *[
                signal.required_instruments
                for signal in [self.input, self.weight, self.half_life]
            ]
        )


@dataclass(frozen=True)
class LinearCombination(Signal):
    """Weighted sum of child signals."""

    def __init__(
        self,
        weights: Sequence[int | float],
        signals: Sequence[Signal | Mapping[str, Any]],
    ) -> None:
        if len(weights) != len(signals):
            raise ValueError("weights and signals must have the same length")
        super().__init__(
            name="LinearCombination",
            params={"weights": list(weights), "signals": list(signals)},
        )

    @property
    def weights(self) -> list[int | float]:
        return self.params["weights"]

    @property
    def signals(self) -> list[Signal]:
        return self.params["signals"]

    def _readable_str(self) -> str:
        return (
            "LinearCombination("
            f"weights={_readable_value(self.weights)}, "
            f"signals={_readable_ref(self.signals)}"
            ")"
        )

    def _expanded_readable_str(
        self,
        label: str,
        expanded_dependencies: list[tuple[str, list[str]]],
    ) -> str | None:
        lines = ["LinearCombination("]
        for weight, signal in zip(self.weights, self.signals, strict=True):
            term_lines = signal.readable_str(expand=True).splitlines()
            if not term_lines:
                continue
            lines.append(f"  {_readable_weight(weight)} * {term_lines[0]}")
            lines.extend(f"    {line}" for line in term_lines[1:])
        lines.append(")")
        return "\n".join(lines)

    def _compact_readable_str(self) -> str:
        lines = ["LinearCombination("]
        for weight, signal in zip(self.weights, self.signals, strict=True):
            term = f"{_readable_weight(weight)} * {_compact_readable_ref(signal)}"
            lines.extend(_prefixed_lines(term, "  ", "    "))
        lines.append(")")
        return "\n".join(lines)

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in self.signals])


__all__ = [
    "Accumulator",
    "BollingerBand",
    "Cond",
    "Constant",
    "EMA",
    "Expression",
    "Hold",
    "Invalid",
    "LinearCombination",
    "Now",
    "PreviousPacket",
    "TimeClock",
    "VolumeClockedEMA",
    "WeightedEMA",
]
