"""RPC request ceiling for the recovered Composer binary.

The pre-V1 Composer learner asks ``getTransaction`` and ``getBlock`` with
``maxSupportedTransactionVersion: 0``, which hides versioned transactions.
``support_v1`` raises that ceiling to at least 1 and leaves every other
field, including a higher ceiling, unchanged. Responses are not rewritten.

Ported from ``supportV1`` in ``staccDOTsol/ftl``
``server/src/solana/composer-rpc-compat.mjs``. The HTTP proxy in that file
is not ported: it forwards to an operator-supplied RPC URL.
"""

from __future__ import annotations

from typing import Any

_VERSIONED = frozenset({"getTransaction", "getBlock"})


def support_v1(request: Any) -> Any:
    """Return a request whose version ceiling is at least 1.

    Unrelated methods are returned unchanged (the same object). The input
    is never mutated.
    """

    if isinstance(request, list):
        return [support_v1(item) for item in request]
    if not isinstance(request, dict) or request.get("method") not in _VERSIONED:
        return request
    params = list(request.get("params") or [])
    while len(params) < 2:
        params.append(None)
    config = params[1] if isinstance(params[1], dict) else {}
    raw_ceiling = config.get("maxSupportedTransactionVersion", 0)
    try:
        ceiling = int(raw_ceiling)
    except (TypeError, ValueError):
        ceiling = 0
    params[1] = {**config, "maxSupportedTransactionVersion": max(1, ceiling)}
    return {**request, "params": params}
