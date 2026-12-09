"""Learned interfaces: account requirements, receipt coverage, deploy pin.

A learned schema is inferred from landed transactions when a program has no
published IDL. Instruction names are hints. Argument bytes stay opaque.
A schema covers a receipt only when the discriminator, account count, and
argument length match. A receipt proves the current binary only when its
slot is at or after the program's last deploy slot.

Rules are taken from ``HANDOFF.md`` and ``learnedRequirements`` /
``interfaceKindOf`` in ``staccDOTsol/ftl`` ``app/src/lib/composer.ts``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class LearnedAccount:
    name: str
    signer: bool = False
    writable: bool = False
    address: str | None = None
    pda: bool = False
    evidence: str | None = None


@dataclass(frozen=True)
class LearnedInstruction:
    name: str
    accounts: tuple[LearnedAccount, ...] = ()
    discriminator: tuple[int, ...] = ()
    arg_len: int = 0
    name_source: str | None = None


@dataclass(frozen=True)
class AccountRequirements:
    auto_filled: tuple[str, ...]
    derived: tuple[str, ...]
    must_provide: tuple[LearnedAccount, ...]
    instruction: str


@dataclass(frozen=True)
class ReceiptShape:
    discriminator: tuple[int, ...]
    account_count: int
    arg_len: int
    slot: int


def name_is_hint(_instruction: LearnedInstruction) -> bool:
    """A learned name is a hint. It may be borrowed from another program."""

    return True


def selector_is_unnamed(instruction: LearnedInstruction) -> bool:
    """``ix_<hex>`` means no published IDL declares that discriminator."""

    return instruction.name.startswith("ix_")


def learned_requirements(instruction: LearnedInstruction) -> AccountRequirements:
    """Fixed addresses and PDA recipes are filled in; every other account is supplied."""

    auto_filled: list[str] = []
    derived: list[str] = []
    must_provide: list[LearnedAccount] = []
    for account in instruction.accounts:
        if account.address:
            auto_filled.append(account.name)
        elif account.pda:
            derived.append(account.name)
        else:
            must_provide.append(account)
    return AccountRequirements(
        auto_filled=tuple(auto_filled),
        derived=tuple(derived),
        must_provide=tuple(must_provide),
        instruction=instruction.name,
    )


def covers(instruction: LearnedInstruction, receipt: ReceiptShape) -> bool:
    """True when a learned shape matches a receipt's discriminator, accounts, and args."""

    return (
        instruction.discriminator == receipt.discriminator
        and len(instruction.accounts) == receipt.account_count
        and instruction.arg_len == receipt.arg_len
    )


def proves_current_binary(receipt_slot: int, last_deploy_slot: int) -> bool:
    """A receipt older than the last deploy proves history, not the live binary."""

    return receipt_slot >= last_deploy_slot


def interface_kind_of(idl_source: str | None, state: str | None = None) -> str:
    """``published`` opens a published IDL; ``learned`` is a reconstructed one."""

    if idl_source == "composer":
        return "learned"
    if idl_source and ("published" in idl_source or "shipped" in idl_source):
        return "published"
    if state in {"ready", "partial"}:
        return "learned"
    return "published"


def instruction_from_mapping(raw: Mapping[str, Any]) -> LearnedInstruction:
    """Read one learned instruction object. Unknown fields are ignored."""

    accounts: list[LearnedAccount] = []
    for item in raw.get("accounts") or []:
        if not isinstance(item, dict):
            continue
        accounts.append(
            LearnedAccount(
                name=str(item.get("name") or ""),
                signer=bool(item.get("signer")),
                writable=bool(item.get("writable")),
                address=item.get("address") if isinstance(item.get("address"), str) else None,
                pda=item.get("pda") is not None,
                evidence=item.get("evidence") if isinstance(item.get("evidence"), str) else None,
            )
        )
    discriminator = raw.get("discriminator") or []
    arg_bytes = raw.get("argBytes") or raw.get("argsHex") or []
    if isinstance(arg_bytes, list) and arg_bytes and isinstance(arg_bytes[0], str):
        arg_len = len(bytes.fromhex(arg_bytes[0])) if arg_bytes[0] else 0
    elif isinstance(arg_bytes, list):
        arg_len = len(arg_bytes)
    else:
        arg_len = int(raw.get("arg_len") or 0)
    return LearnedInstruction(
        name=str(raw.get("name") or ""),
        accounts=tuple(accounts),
        discriminator=tuple(int(part) for part in discriminator),
        arg_len=arg_len,
        name_source=raw.get("nameSource") if isinstance(raw.get("nameSource"), str) else None,
    )
