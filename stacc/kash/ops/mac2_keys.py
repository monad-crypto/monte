"""Print the public half of Solana keypair files under KASH_KEY_SCAN_ROOTS.

Colon-separated directories. Prints base58(public key) and the file path.
Does not print secret key bytes. Exits without scanning when the env var is unset.
"""
import glob
import json
import os
import sys

ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58(raw: bytes) -> str:
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = ALPHABET[r] + out
    for byte in raw:
        if byte == 0:
            out = "1" + out
        else:
            break
    return out or "1"


def main() -> int:
    raw = os.environ.get("KASH_KEY_SCAN_ROOTS", "").strip()
    if not raw:
        print(
            "set KASH_KEY_SCAN_ROOTS to a colon-separated list of directories",
            file=sys.stderr,
        )
        return 2
    patterns: list[str] = []
    for base in (os.path.expanduser(p) for p in raw.split(":") if p):
        patterns += [base + "/*.json", base + "/*/*.json", base + "/*/*/*.json"]
    seen: set[str] = set()
    for pattern in patterns:
        for path in glob.glob(pattern):
            try:
                if path in seen or os.path.getsize(path) > 4096:
                    continue
                seen.add(path)
                data = json.load(open(path))
                arr = data if isinstance(data, list) else (
                    data.get("secretKey") if isinstance(data, dict) else None
                )
                if not (isinstance(arr, list) and len(arr) == 64 and isinstance(arr[0], int)):
                    continue
                print(b58(bytes(arr[32:64])), path)
            except Exception:
                pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
