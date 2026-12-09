"""Published Composer audit outcomes.

Each row is a controller checked in ``composer-runs/2026-10-19`` and the
class the ledger recorded. None of them is a finding. The source path is
the audit write-up in ``staccDOTsol/the-composer-rescue`` at commit
``0d8dca53``; this module does not copy those write-ups.

``README_CASES`` are the six rows the repository README states with a
number. They are re-checked through ``monte.composer.gate``.
"""

from __future__ import annotations

from dataclasses import dataclass

from monte.composer.gate import Accounting, Bar, RouteClass, classify

_ALL = frozenset(Bar)
_SOURCE = "composer-runs/2026-10-19"


@dataclass(frozen=True)
class AuditRow:
    controller: str
    recorded: RouteClass
    source_path: str
    note: str


@dataclass(frozen=True)
class CheckedCase:
    """A README scoreboard row with enough accounting to re-run the gate."""

    controller: str
    bars: frozenset[Bar]
    accounting: Accounting
    expected: RouteClass


def _row(controller: str, recorded: RouteClass, filename: str, note: str) -> AuditRow:
    return AuditRow(controller, recorded, f"{_SOURCE}/{filename}", note)


AUDITS: tuple[AuditRow, ...] = (
    _row("Hylo Exchange JitoSOL/xSOL", RouteClass.CONSERVED_NEGATIVE, "hylo-exchange-security-audit.md", "Caller loss matched protocol fees."),
    _row("OnRe USDG/ONyc", RouteClass.CONSERVED_NEGATIVE, "onre-current-mainnet-outsider-audit.md", "Caller loss; lender vaults conserved."),
    _row("Jupiter DEX-peg vault 103", RouteClass.CONSERVED_NEGATIVE, "jup-v103-audit/dual-flash-report.md", "Tested route lost USDC before network fees."),
    _row("Meteora Lock", RouteClass.GATED, "locp-current-mainnet-audit.md", "Outsider updates failed stored-authority checks."),
    _row("AlphaQ CASH/USDC", RouteClass.CONSERVED_NEGATIVE, "alphaq-current-mainnet-audit.md", "Tested compositions repaid and lost USDC."),
    _row("Validator Bonds", RouteClass.GATED, "vbond-current-claim-gate.md", "Claim rejected before movement."),
    _row("Jupiter YOLO", RouteClass.GATED, "yolov-final-audit.md", "Outsider paths failed keeper or owner checks."),
    _row("Hadron", RouteClass.CONSERVED_NEGATIVE, "hadron-live-audit-summary.md", "Tested cycles were negative."),
    _row("TesseraV", RouteClass.CONSERVED_NEGATIVE, "tessera-current-audit.md", "Tested independent exits were negative."),
    _row("STAND DUSD", RouteClass.GATED, "stand-dusd-current-audit.md", "Outsider request hit a fixed signer gate."),
    _row("Jupiter DEX-peg vault 95", RouteClass.CONSERVED_NEGATIVE, "jupiter-v95-validation.md", "Tested manipulation did not reach liquidation."),
    _row("Byreal CLMM", RouteClass.CONSERVED_NEGATIVE, "byreal-current-audit.md", "Tested exits lost value."),
    _row("Kipseli", RouteClass.CONSERVED_NEGATIVE, "kipseli-current-audit.md", "Round trip lost lamports after fees."),
    _row("2rU1o native stake", RouteClass.GATED, "2rU1o-current-audit/audit-report.md", "Outsider fee redirection failed an authority check."),
    _row("Deriverse", RouteClass.GATED, "deriverse-current-withdrawal-gates.md", "Outsider withdraw failed a wallet check."),
    _row("SVSPx stake pool", RouteClass.CONSERVED_NEGATIVE, "svsp-current-mainnet-audit.md", "No tested route produced an outsider gain."),
    _row("SolFi V2", RouteClass.CONSERVED_NEGATIVE, "solfi-v2-current-audit.md", "Tested cycles repaid and lost USDC."),
    _row("Bison", RouteClass.CONSERVED_NEGATIVE, "bison-current-route-gate.md", "Vault transfers conserved; later envelope rolled back."),
    _row("PancakeSwap", RouteClass.INCOMPLETE, "pancake-outsider-signed-gate.md", "Exit quote unavailable; no profit claim."),
    _row("Perena", RouteClass.CONSERVED_NEGATIVE, "perena-validation-report.md", "Tested controls lost stable units."),
    _row("Fragmetric", RouteClass.GATED, "fragmetric-current-signed-audit.md", "Outsider substitution failed authorization."),
    _row("XP1BR ONyc", RouteClass.CONSERVED_NEGATIVE, "xp1br-onyc-current-audit.md", "Tested route ended with no outsider token gain."),
    _row("JupUSD prediction", RouteClass.GATED, "jupusd-prediction-controller-audit.md", "Outsider mutations failed owner or keeper gates."),
    _row("Orca staking", RouteClass.INCOMPLETE, "next-controller-orca-staking-readonly-gate.md", "Under review in the source ledger; not a finding."),
)


README_CASES: tuple[CheckedCase, ...] = (
    CheckedCase(
        "Hylo Exchange JitoSOL/xSOL",
        _ALL,
        Accounting(caller_delta=-17339, vault_deltas=(17339,)),
        RouteClass.CONSERVED_NEGATIVE,
    ),
    CheckedCase(
        "OnRe USDG/ONyc",
        _ALL,
        Accounting(caller_delta=-2_860_000, vault_deltas=(2_860_000,)),
        RouteClass.CONSERVED_NEGATIVE,
    ),
    CheckedCase(
        "Jupiter DEX-peg vault 103",
        _ALL,
        Accounting(caller_delta=-2060, vault_deltas=(2060,)),
        RouteClass.CONSERVED_NEGATIVE,
    ),
    CheckedCase(
        "Meteora Lock",
        _ALL,
        Accounting(caller_delta=0, vault_deltas=(0,), persisted=False),
        RouteClass.GATED,
    ),
    CheckedCase(
        "AlphaQ two-provider",
        _ALL,
        Accounting(caller_delta=-836, vault_deltas=(836,)),
        RouteClass.CONSERVED_NEGATIVE,
    ),
    CheckedCase(
        "AlphaQ three-provider",
        _ALL,
        Accounting(caller_delta=-1103, vault_deltas=(1103,)),
        RouteClass.CONSERVED_NEGATIVE,
    ),
    CheckedCase(
        "Validator Bonds",
        _ALL,
        Accounting(caller_delta=0, vault_deltas=(0,), persisted=False),
        RouteClass.GATED,
    ),
)


def findings() -> tuple[AuditRow, ...]:
    return tuple(row for row in AUDITS if row.recorded is RouteClass.FINDING)


def case_class(case: CheckedCase) -> RouteClass:
    return classify(case.bars, case.accounting)
