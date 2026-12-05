# Security Policy

This repository contains software that records live market feeds, signs cryptographic messages and blockchain transactions, and submits real orders to financial venues. We take security seriously and appreciate responsible disclosure of any vulnerabilities.

---

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, pull requests, or discussions.**

Instead, report them privately via:

- **GitHub Private Vulnerability Reporting:** Use the **Security → Report a vulnerability** button on this repository *(recommended)*.
- **Email:** `algo-security@monad.xyz`

When reporting, please include:

- A clear description of the vulnerability and its potential impact (e.g., key exposure, signing flaw, order-execution bypass, denial of service, or parser crash on untrusted venue data).
- Steps to reproduce, proof-of-concept input, or affected files/commits.
- Any suggested mitigation or patch, if you have one.

We will acknowledge receipt within 3 business days and work with you on validation, remediation, and coordinated disclosure.

---

## Scope & Security Practices in This Repo

- **Dependency auditing:** CI runs `cargo deny check advisories` on every pull request, push to `main`, and on a daily schedule (see [.github/workflows/advisories.yml](.github/workflows/advisories.yml) and [deny.toml](deny.toml)).
- **Cryptographic dependencies:** Signing code uses memory-zeroing (`zeroize`) and pins critical cryptographic crates to exact reviewed versions in [Cargo.toml](Cargo.toml).
- **Risk controls & shadow mode:** Live strategies start in `Stopped` mode by default and support shadow mode for end-to-end validation before submitting real orders.

---

## Operational Security for Users

If you run this software with real funds:

1. **Never commit secrets:** Keep private keys, venue API credentials, RPC tokens, and `.env` files out of Git.
2. **Isolate operator UIs:** `LiveViewer` binds to `127.0.0.1:8787` by design and has operator controls. Never expose it directly to the public internet—access it over an SSH tunnel or authenticated private network.
3. **Start in shadow mode:** Validate configs, feed health, and order sizing in shadow mode and on testnet / minimum size before enabling live execution.
4. **Least-privilege host setup:** Follow [Users and Permissions](docs/operations/users-and-permissions.md) to separate service accounts, key files, and operator access.
5. **No warranty:** Algorithmic trading carries significant financial risk. Review all strategy, risk, and execution code before deploying with live capital.
