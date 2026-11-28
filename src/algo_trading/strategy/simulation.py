from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import subprocess
from typing import Any, Mapping, Sequence

from algo_trading.market_data.venue_names import canonicalize_payload
from .strategies import Strategy

JsonObject = dict[str, Any]


@dataclass(frozen=True)
class SimulatorConfig:
    instrument: str
    submit_latency_to_md_ms: int = 0
    cancel_latency_to_md_ms: int = 0
    modify_latency_to_md_ms: int | None = None
    fill_delta_vs_md_ms: int = 0
    # On a level venue, the share of a level's cancel that was ahead of an
    # order is (ahead / level) ** exponent; None keeps the simulator's 2.
    level_cancel_ahead_exponent: float | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "instrument": self.instrument,
            "submit_latency_to_md_ms": self.submit_latency_to_md_ms,
            "cancel_latency_to_md_ms": self.cancel_latency_to_md_ms,
            "fill_delta_vs_md_ms": self.fill_delta_vs_md_ms,
        }
        if self.modify_latency_to_md_ms is not None:
            payload["modify_latency_to_md_ms"] = self.modify_latency_to_md_ms
        if self.level_cancel_ahead_exponent is not None:
            payload["level_cancel_ahead_exponent"] = self.level_cancel_ahead_exponent
        return payload


SimulatorConfigInput = SimulatorConfig | Sequence[SimulatorConfig]


@dataclass(frozen=True)
class SimulationOutput:
    actions_csv: Path
    responses_csv: Path
    states_csv: Path | None = None
    #: Write ``actions_csv``, ``responses_csv`` (which holds the fills), and
    #: ``states_csv``.
    #: Off by default: the summary does not need them.
    write_csvs: bool = False

    @property
    def states_csv_path(self) -> Path:
        return self.states_csv or self.actions_csv.with_name("states.csv")

    def to_dict(self) -> JsonObject:
        return {
            "actions_csv": str(self.actions_csv),
            "responses_csv": str(self.responses_csv),
            "states_csv": str(self.states_csv_path),
            "write_csvs": self.write_csvs,
        }


@dataclass(frozen=True)
class SimulationResult:
    summary: JsonObject
    actions_csv: Path
    responses_csv: Path
    states_csv: Path
    stdout: str
    stderr: str


@dataclass(frozen=True)
class SimulationCase:
    name: str
    strategy: Strategy
    output: SimulationOutput
    strategy_json: Path | None = None
    #: Replaces the batch's ``starting_positions`` for this case.
    starting_positions: Mapping[str, int | float] | None = None

    @property
    def strategy_json_path(self) -> Path:
        return self.strategy_json or self.output.actions_csv.with_name("strategy.json")

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "name": self.name,
            "strategy_path": str(self.strategy_json_path),
            "output": self.output.to_dict(),
        }
        if self.starting_positions is not None:
            payload["starting_positions"] = dict(self.starting_positions)
        return payload


@dataclass(frozen=True)
class SimulationBatchResult:
    summary: JsonObject
    outputs: Mapping[str, SimulationOutput]
    stdout: str
    stderr: str


@dataclass(frozen=True)
class StrategySimulationBatch:
    cases: Sequence[SimulationCase]
    market_data_root: Path
    start_ns: int
    end_ns: int
    simulator: SimulatorConfigInput
    instruments: Sequence[str] | None = None
    init_ns: int | None = None
    default_tick_size: float = 0.000001
    tick_sizes: Mapping[str, int | float] = field(default_factory=dict)
    #: Each instrument's size step and minimum order value (in quote), as its
    #: live venue sets them; a reducing actor sizes orders by them.
    size_steps: Mapping[str, int | float] = field(default_factory=dict)
    min_order_notionals: Mapping[str, int | float] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    config_json: Path | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy_cases": [case.to_dict() for case in self.cases],
            "market_data_root": str(self.market_data_root),
            "instruments": (
                list(self.instruments)
                if self.instruments is not None
                else self._infer_instruments()
            ),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "default_tick_size": self.default_tick_size,
            "tick_sizes": dict(self.tick_sizes),
        }
        _add_simulator_payload(payload, self.simulator)
        if self.init_ns is not None:
            payload["init_ns"] = self.init_ns
        if self.size_steps:
            payload["size_steps"] = dict(self.size_steps)
        if self.min_order_notionals:
            payload["min_order_notionals"] = dict(self.min_order_notionals)
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @property
    def config_json_path(self) -> Path:
        if self.config_json is not None:
            return self.config_json
        if not self.cases:
            raise ValueError("simulation batch requires at least one case")
        return self.cases[0].output.actions_csv.parent / "simulation.json"

    def run(
        self,
        repo_root: Path,
        *,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> SimulationBatchResult:
        if not self.cases:
            raise ValueError("simulation batch requires at least one case")
        for case in self.cases:
            case.output.actions_csv.parent.mkdir(parents=True, exist_ok=True)
            case.output.responses_csv.parent.mkdir(parents=True, exist_ok=True)
            case.output.states_csv_path.parent.mkdir(parents=True, exist_ok=True)
            case.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
            case.strategy_json_path.write_text(
                case.strategy.to_json(),
                encoding="utf-8",
            )
        config_path = self.config_json_path
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(self.to_json(), encoding="utf-8")

        completed = run_strategy_simulation_binary(
            config_path, repo_root, cargo=cargo, env=env
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "strategy simulation batch failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )

        return SimulationBatchResult(
            summary=json.loads(completed.stdout),
            outputs={case.name: case.output for case in self.cases},
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def _infer_instruments(self) -> list[str]:
        instruments: set[str] = set()
        for case in self.cases:
            instruments.update(
                str(feed["instrument"]) for feed in case.strategy.to_dict()["feeds"]
            )
        return sorted(instruments)


@dataclass(frozen=True)
class StrategySimulation:
    strategy: Strategy
    market_data_root: Path
    start_ns: int
    end_ns: int
    output: SimulationOutput
    simulator: SimulatorConfigInput
    instruments: Sequence[str] | None = None
    init_ns: int | None = None
    default_tick_size: float = 0.000001
    tick_sizes: Mapping[str, int | float] = field(default_factory=dict)
    #: Each instrument's size step and minimum order value (in quote), as its
    #: live venue sets them; a reducing actor sizes orders by them.
    size_steps: Mapping[str, int | float] = field(default_factory=dict)
    min_order_notionals: Mapping[str, int | float] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    strategy_json: Path | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy_path": self._strategy_path_for_spec(),
            "market_data_root": str(self.market_data_root),
            "instruments": (
                list(self.instruments)
                if self.instruments is not None
                else self._infer_instruments()
            ),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "default_tick_size": self.default_tick_size,
            "tick_sizes": dict(self.tick_sizes),
            "output": self.output.to_dict(),
        }
        _add_simulator_payload(payload, self.simulator)
        if self.init_ns is not None:
            payload["init_ns"] = self.init_ns
        if self.size_steps:
            payload["size_steps"] = dict(self.size_steps)
        if self.min_order_notionals:
            payload["min_order_notionals"] = dict(self.min_order_notionals)
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @property
    def strategy_json_path(self) -> Path:
        return self.strategy_json or self.output.actions_csv.with_name("strategy.json")

    def _strategy_path_for_spec(self) -> str:
        path = self.strategy_json_path
        if path.is_absolute():
            return str(path)
        try:
            return str(path.relative_to(self.output.actions_csv.parent))
        except ValueError:
            return str(path)

    def run(
        self,
        repo_root: Path,
        *,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> SimulationResult:
        self.output.actions_csv.parent.mkdir(parents=True, exist_ok=True)
        self.output.responses_csv.parent.mkdir(parents=True, exist_ok=True)
        self.output.states_csv_path.parent.mkdir(parents=True, exist_ok=True)
        config_path = self.output.actions_csv.parent / "simulation.json"
        self.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
        self.strategy_json_path.write_text(
            self.strategy.to_json(),
            encoding="utf-8",
        )
        config_path.write_text(self.to_json(), encoding="utf-8")

        completed = run_strategy_simulation_binary(
            config_path, repo_root, cargo=cargo, env=env
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )

        return SimulationResult(
            summary=json.loads(completed.stdout),
            actions_csv=self.output.actions_csv,
            responses_csv=self.output.responses_csv,
            states_csv=self.output.states_csv_path,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def _infer_instruments(self) -> list[str]:
        return [str(feed["instrument"]) for feed in self.strategy.to_dict()["feeds"]]


def _add_simulator_payload(
    payload: JsonObject,
    simulator: SimulatorConfigInput,
) -> None:
    if isinstance(simulator, SimulatorConfig):
        payload["simulator"] = simulator.to_dict()
        return
    simulators = list(simulator)
    if not simulators:
        raise ValueError("simulation requires at least one simulator")
    payload["simulators"] = [item.to_dict() for item in simulators]


def run_strategy_simulation_binary(
    config_path: Path,
    repo_root: Path,
    *,
    cargo: str = "cargo",
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run the `strategy_simulation` binary on a config file without raising on
    failure; the caller checks `returncode`."""
    run_env = os.environ.copy()
    if env is not None:
        run_env.update(env)
    return subprocess.run(
        [
            cargo,
            "run",
            "-q",
            "-p",
            "algo-mm-runtime",
            "--bin",
            "strategy_simulation",
            "--",
            "--config",
            str(config_path),
        ],
        cwd=repo_root,
        env=run_env,
        text=True,
        capture_output=True,
        check=False,
    )
