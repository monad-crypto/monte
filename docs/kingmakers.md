ISSN 2379-5980 (online)
DOI 10.5281/zenodo.24758966
LEDGER submission, Version 2.0.0
Supersedes v1 preprint (October 2026) and earlier opening-price dispersion submission [18]
Repository: `staccDOTsol/the-book`, branch `kingmaker-test` (commits `5311e50`, `9838e55`) and v2 cold-record package
Frozen rig list: `forensics/kingmaker/frozen/2026-10-13.json` (SHA-256: `[PENDING_RPC_RUN: compute sha256sum from branch kingmaker-test before Zenodo v2 upload]`)

# Kingmakers: Liquidity Rigs and Which Identical Charts Run

**Jarett Dunn**

Independent researcher.

## Abstract

On the Pons launchpad on Robinhood Chain (chain ID 4663), launches that share four curve parameters trade on identical bonding-curve mathematics, so the curve cannot explain why one chart runs and another does not. We test whether liquidity rigs, defined behaviorally as wallets that add liquidity to side pools across many new tokens, are associated with which identical charts run. The main window covers 58,430 factory launches, of which 45,770 are ETH-quoted, 40,113 traded, and 12,871 traded launches share identical curve immutables (`phantomQuote` 1.68 ETH, trade fee 100 basis points, creator tax 200 basis points, and graduation threshold 4.2 ETH), alongside 2,671,304 curve events and 131,156 positive side-pool liquidity additions. We identify 259 rigs on the first half of launches (22,885 launches) by an outcome-free rule, freeze the list, and test the second half. Matching each treated chart to an unblessed control in the same curve state, with the same retail participation and pre-treatment creator spending, just before the rig arrived, rig liquidity is associated with graduation of 12.0% versus 5.6% (+6.4 percentage points, 95% creator-clustered interval 1.6 to 11.2, one-sided p = 0.004, 10,000 resamples). The association replicates in an untouched earlier holdout window of 181,768 factory launches (36,023 identical-math launches), both with the frozen rig list (13.4% versus 10.0%, +3.4 points [0.9, 6.0], p = 0.003) and with rigs re-derived inside the holdout by the frozen rule (12.7% versus 7.6%, +5.1 points [2.1, 8.1], p = 0.0002).

Two identification facts qualify this read. Same-day matched pairs, which remove the multi-launch cross-day variation used to define a rig, show no reliable difference (-1.5, +0.4, and +2.0 points across the three tests, all intervals spanning zero). Charts about to be blessed already show greater curve progress in the prior 60 seconds in two of three lead checks (+0.029 [0.009, 0.049] on the main window and +0.079 [0.058, 0.101] on the re-derived holdout; +0.009 [-0.005, 0.023] on the frozen-list holdout). We therefore report the pooled Table 1 estimate as an association that survives pre-treatment state matching, not as a fully unconfounded causal estimate. A preregistered robustness program specifies placebo rigs, a quote-only versus executed-fill liquidity-slice split, a five-minute donut hole, two-way and randomization inference, and an aggregator routing replay against the companion forensic record (70% to 98% static fee tiers on XGAS.DEV, an empty-pool quoted price ladder of about 17 times, and a 19.92 USDG per-fill side payment) to bound the channels that can produce the gap. On the 153 held-out launches that graduated, curve fees were 26.43 ETH, creator tax was 42.98 ETH, graduated pools held 372.70 ETH of principal at cutoff block 87,700,165, and rig curve flow was -0.20 ETH. Retail loss is not identified by this archive: ERC-20 transfers, graduated-pool hook fees, and off-chain hedges are missing, and remaining tokens marked against graduated pools exceed the ETH held in them. A separate descriptive calibration of 201 Solana pump.fun tokens (`pumpfun_shape_scores.json`) isolates a modal twin-pool dust template from a smaller multi-pool subset and guards against cross-chain overclaims without entering any Robinhood Chain estimator. Within identical mathematics, charts a rig touches graduate more often. The actors are addresses. This paper does not identify persons, motives, common control, or a closed profit and loss. The 259 addresses are a behavioral cohort, not an identified firm or a proven coalition.

**Keywords:** bonding curves; liquidity provision; launchpads; automated market makers; causal inference; risk-set matching; launchpad forensics; Robinhood Chain; Pons

**Author firewall.** None of the 49 addresses associated with the author screened in v1 is on the frozen rig list or the frozen early-buyer list. Section 6.7 publishes the expanded firewall set `F` (including the 3 October 2026 hookless launch-cursor keeper addresses) and preregisters five contamination and sensitivity tests to be re-run on the full collector archive before v2 citation.

---

## 1. Introduction

A memecoin launchpad sells every new token on the same bonding curve. Two launches with the same curve parameters face the same price function: the same ETH buys the same number of tokens at the same point on the curve, and both graduate to an exchange pool at the same reserve threshold. If one chart runs and the other does not, the difference cannot be in the curve. This paper asks where it is.

The claim is kingmaking. A small, recurring set of wallets, specific as on-chain addresses, is associated with which identical charts run. The chain does not attach a natural person to a wallet, so the actors stay addresses. They are liquidity rigs: wallets that add liquidity to side pools, defined as Uniswap v4 and v3 pools on a launch token outside the launchpad's own pool, across many new tokens. Their liquidity addition is the blessing. We test four propositions: (1) a specific behavioral cohort of addresses blesses a small share of launches; (2) blessed charts graduate more often than matched unblessed charts in the same pre-blessing curve state; (3) on the charts that graduate, observed event principal traces where ETH sits (curve charges and graduated-pool reserves rather than rig curve profit) while leaving retail loss not identified by this archive; and (4) because the curve mathematics is identical across compared tokens, the remaining variation lies in who trades and who supplies liquidity.

The setting removes the usual cross-token confound. Most studies of token manipulation compare tokens that differ in contract design, fee structure, and supply mechanics at once [8, 9, 10, 11]. On Pons, 12,871 traded launches in our main window share exactly the same four curve parameters, read directly from each curve contract by `eth_call`. Within that group the price function is fixed, and the remaining variation is in trading and liquidity provision. Every curve trade names its receiving wallet, every side-pool liquidity change can be attributed to its transaction sender (`tx.from`), and every swap after graduation can be attributed to its transaction sender.

We designed the empirical test to resist hindsight tuning. The rule defining a rig was written down before outcomes were computed, the rig list is built solely from the first half of main-window launches, and the primary test evaluates the second half. When an adversarial review showed that our initial checkpoint-matching design conditioned on a post-treatment consequence of blessing, we recorded a corrected risk-set design before running it and applied it unchanged to an earlier two-week holdout window of 181,768 launches that no prior estimate had touched [5, 6]. On 14 October 2026 we recorded a further revision repairing a post-treatment creator-buy leak and adding caliper, momentum, same-day, and 60-second lead diagnostics [24]. Version 2.0.0 elevates those identification facts to the main text, reconciles four metric joins against the companion forensic record (`staccDOTsol/the-book`), establishes an explicit attribution and author-firewall boundary, preregisters a frozen robustness battery (`preregistration.md`), and adds a descriptive cross-chain calibration on Solana `pumpfun_shape_scores.json` strictly separated from Robinhood Chain 4663 inference.

This paper replaces our earlier submission, which measured opening-price dispersion and chart provenance but tested no hypothesis about recurring LP actors [18].

---

## 2. Related Work and Contribution

**Liquidity and execution.** The automated market maker mechanics used here are established. Uniswap's concentrated-liquidity design and the v4 `PoolManager` architecture fix how a tick range, a static fee, and a swap produce a price path [3]. Zhu et al. distinguish total value locked from liquidity concentration and evaluate fixed-size two-sided quotes at 5- and 30-basis-point tiers, far below the 79% to 99% static fee tiers observed among adds by the ten largest frozen rigs here [13]. Kirste et al. compare AMM market-impact functions [21], and Barbon and Ranaldo compare size-dependent execution costs across centralized and decentralized venues [20]. Adams et al. separate interface quotes from realized execution and decompose gas, LP fees, price impact, and slippage [14]. Lehar, Parlour, and Zoican analyze fee-tier fragmentation and endogenous liquidity supply [12]; their high-fee equilibrium does not map onto static 50% to 99% pools. Sadeghi et al. distinguish LP markouts from realized profit [22]. These papers rule out any claim here to new theoretical results on AMM price impact, execution cost, or LP returns; we apply their mechanics without claiming to extend them.

**Manipulation of new tokens.** A distinct literature studies manipulation directly. Xu and Livshits analyze pump-and-dump schemes coordinated in public channels [8]. Cernera et al. map token spam, rug pulls, and sniper bots on Ethereum and BNB Smart Chain [9]. Naviglio, Tarantelli, and Lillo study price manipulation schemes and sellability for new tokens on decentralized exchanges [10]. Victor and Weintraud detect wash trading on decentralized exchanges from account and transaction graphs [11], and Cong et al. identify wash trading from statistical regularities in exchange-reported volume [23]. Those studies identify schemes from public announcements, token-level price crashes, or circular trading graphs. None holds the bonding-curve price function identically fixed across tens of thousands of launches, and none estimates the graduation gap associated with an outcome-free behavioral cohort of recurring side-pool LPs.

**Contribution.** A bonding-curve launchpad fixes the price function identically across thousands of launches, permitting a comparison unavailable in heterogeneous token samples: two charts with identical curve mathematics and matched pre-treatment state, one of which receives a rig liquidity add. We contribute: (i) an outcome-free behavioral definition of a recurring high-frequency LP cohort from public liquidity events (explicitly not a finding of a cartel, firm, or single operator); (ii) balanced risk-set matching on pre-blessing state alongside transparent reporting of pre-treatment lead and same-day diagnostics; (iii) out-of-sample replication on held-out main-window launches and an untouched earlier holdout window with frozen rules; (iv) a flow-identity ledger on graduated charts showing that curve charges and pool reserves retain ETH while retail loss is not identified by the observed archive; and (v) a preregistered robustness suite and cross-chain calibration separating Robinhood Chain 4663 inference from descriptive Solana pool-shape telemetry.

---

## 3. Setting and Definitions

### 3.1 The Pons Bonding Curve

Each Pons V2 launch deployed by factory `0x7eD598BcEf8bd9Edd8C97A195C6d13f40801EC7e` creates a constant-product bonding curve whose price function is determined by four contract immutables: a virtual quote reserve (`phantomQuote`), a trade fee (`feeBps`), a creator tax (`creatorTaxBps`), and a graduation threshold (`graduationThreshold`) [1, 2]. Fee and creator tax are assessed on the ETH leg of every buy and sell. When net ETH on the curve reaches `graduationThreshold`, the curve emits `CurveCompleted` and graduates: its reserves seed a full-range Uniswap v4 pool bound to the Pons V2 Meme Hook `0xE5e702641Ea86F4ae6cC3cDaeD2B886f976Be044`, and that initial graduation position is locked [1].

In our main window, 12,871 traded launches share `phantomQuote` = 1.68 ETH, `feeBps` = 100 (1.0%), `creatorTaxBps` = 200 (2.0%), and `graduationThreshold` = 4.2 ETH, each read directly from the curve contract via `eth_call`. We call these **identical-math launches**. Within this cohort, graduation is a deterministic function of net ETH accumulated on the curve, and we define curve progress as net ETH on the curve divided by 4.2 ETH.

### 3.2 Rigs, Blessing, and Retail

A **side pool** is a Uniswap v4 pool on `PoolManager` `0x8366a39CC670B4001A1121B8F6A443A643e40951` with the launch token as one currency and a hook address other than the Pons V2 Meme Hook `0xE5e702641Ea86F4ae6cC3cDaeD2B886f976Be044`, or a Uniswap v3 pool containing the launch token [3]. A **liquidity add** is a v4 `ModifyLiquidity` event with positive liquidity delta, or a v3 `Mint`. The **LP actor** is the adding transaction's sender (`tx.from`); shared router or manager contracts such as the Uniswap v4 `PositionManager` `0x58daec3116aae6D93017bAAea7749052E8a04fA7` are never actors [4]. A **rig** is an LP actor that added side-pool liquidity on at least five distinct first-half launches within 24 hours of each launch. The rule uses no graduation or price outcomes. A chart is **blessed** once a rig adds side-pool liquidity on it. Static fees on rig adds are reported as a full distribution in Table R2 rather than collapsed to a single interval.

A chart **runs** if its bonding curve graduates within 24 hours of launch. Graduation is defined strictly by `CurveCompleted` or net ETH on the curve reaching 4.2 ETH. Graduation is never defined by a side-pool mid price. Empty-pool `Initialize` calls can walk a quoted side-pool price without any trade occurring; the roughly 17-fold quoted ladder on the XGAS.DEV sibling pool is the documented case study (Section 6.7.2). Quoted side-pool prices never enter our outcome variable.

**Retail** is defined in the drain and risk-set eligibility rules as every wallet that is not the launch creator, not a frozen rig, not on the frozen early-buyer list of Appendix L, and not a high-frequency wallet, where a high-frequency wallet is any address trading more than ten distinct launches in the study window. That ten-launch threshold was fixed before the drain analysis ran.

#### 3.2.1 Rig Rule Written as Code

A wallet `w` is a rig in window `W` if and only if:

```text
let A(w) = { launch l in first_half(W) :
             exists a v4 ModifyLiquidity or v3 Mint event e
             with positive liquidity_delta
             on a side pool of l
             and lower(tx.from(e)) == lower(w)
             and timestamp(e) - launch_time(l) <= 24 hours }
|A(w)| >= 5
```

Here `side pool of l` means a Uniswap v4 pool on `PoolManager` `0x8366a39CC670B4001A1121B8F6A443A643e40951` containing `l` with `hook != 0xE5e702641Ea86F4ae6cC3cDaeD2B886f976Be044`, or any Uniswap v3 pool containing `l`. Shared infrastructure contracts, including `PositionManager` `0x58daec3116aae6D93017bAAea7749052E8a04fA7`, are excluded as actors; the LP actor is always `eth_getTransactionByHash(e.txHash).from`. Blessing of launch `l` is the earliest timestamp at which any frozen rig satisfies the positive-add condition on `l`. The rule uses no post-launch market outcome other than the launch timestamp itself.

### 3.3 What the Rig Definition Is Not

A rig is an on-chain address meeting the behavioral rule in Section 3.2. The rule is strictly behavioral. It does not identify a natural person, a legal entity, a firm, or a single coordinating operator. Two independent copybots that each add side-pool liquidity on five distinct first-half launches within 24 hours are two rigs under this definition. A bot-as-a-service used by unrelated customers can appear as one rig or as many rigs depending on `tx.from`.

Shared use of the official Uniswap v4 `PositionManager` `0x58daec3116aae6D93017bAAea7749052E8a04fA7` is the default v4 LP execution path and is not a coordination signal. Shared use of the OKX public DEX Router `0x6e2a35a7ad683cf634d91492d73bb7ff774c6919` is a venue observation, not a common-control link; the companion forensic record formally retracted an earlier inference treating that public contract as a private cross-chain helper on 3 October 2026 [19]. Common control across the 259 addresses is not identified and is not required for the statistical contrast in Table 1. None of the 49 author-associated addresses screened in v1 is a rig. The estimand in Table 1 is the graduation difference associated with a first side-pool liquidity add by a recurring high-frequency LP cohort member relative to a matched unblessed chart in the same observed curve state. It is not an estimate of a cartel or a proven common-ownership network. Section 7 (Table 6) formalizes the attribution boundary separating chain infrastructure, launchpad contracts, public routers, third-party EOAs, author tooling, and external litigation.

---

## 4. Data

All Robinhood Chain (chain ID 4663) data in v1 come from a single public JSON-RPC provider (`https://rpc.mainnet.chain.robinhood.com`) whose log entries carry block timestamps [7].

**Main window.** Launches span 28 September 2026 17:45 UTC to 12 October 2026 17:44 UTC (blocks 74,986,765 to 86,859,346), with curve and pool trades followed through block 87,700,165 on 13 October 2026. The factory `0x7eD598BcEf8bd9Edd8C97A195C6d13f40801EC7e` emitted 58,430 launches, of which 45,770 are ETH-quoted (`pairToken == 0x0000000000000000000000000000000000000000`) and 40,113 traded on the bonding curve. Within those traded launches, 12,871 satisfy the identical-math curve parameters. The main archive records 2,671,304 curve events (`CurveBuy`, `CurveSell`, `CurveCompleted`); 11,366 Uniswap v4 and 56 Uniswap v3 side pools carrying 299,699 liquidity events, of which 131,156 are positive adds each joined to `tx.from`; 501,367 side-pool swaps; and, across the 153 held-out identical-math launches that graduated, 523,043 graduated-pool swaps each joined to `tx.from`.

**Holdout window.** The untouched earlier holdout covers launches from 13 September 2026 20:13 UTC to 27 September 2026 20:13 UTC (blocks 62,231,755 to 74,216,090), with trades followed to 28 September 2026 20:13 UTC. It contains 181,768 factory launches, 7,502,056 curve events, and 33,838 v4 plus 86 v3 side pools with 249,494 positive liquidity adds. Its 36,023 launches matching the frozen four-parameter curve key form the holdout test set. No launch appears in both windows, and no empirical statistic in this paper was computed on the holdout before the frozen rules were applied to it.

**Launch-volume regime across windows (Join C).** The holdout window contains 181,768 factory launches against 58,430 in the main window. Both windows span 14 days. Average daily factory emissions are 12,983.4 launches per day in the holdout versus 4,173.6 launches per day in the main window, a 3.11-fold difference in factory launch rate. By comparison, the companion 24-hour firehose slice inside the main window (blocks 77,940,490 to 78,796,050, 2 October 04:17:55 UTC to 3 October 04:17:55 UTC) recorded 5,767 `TokenLaunched` events (4,628 ETH-paired, 228 USDG-paired, 911 other ERC-20 paired), above the main-window daily mean and well below the holdout daily mean. Despite the 3.11-fold volume drop, the identical-math share of factory launches is stable across windows: 19.8% in the holdout (36,023 of 181,768) and 22.0% in the main window (12,871 of 58,430), or 32.1% of traded ETH-quoted main-window launches (12,871 of 40,113). Table R3 preregisters the full daily UTC emission series (`scripts/daily_launches.py`) to verify whether the volume shift reflects a market regime change rather than a collector discrepancy. Until Table R3 is populated from live RPC logs, Section 6.2 treats the holdout replication as a test in a higher-emission market regime (3.11 times daily factory volume) and reads the holdout interval (+3.4 points) as the more conservative estimate rather than treating both fortnights as an identical stationary market.

**Table R3. Daily Pons V2 factory emissions across holdout and main windows (Join C).** Producer: `scripts/daily_launches.py` using verified `TokenLaunched` topic0 `0x8d4aad4953d0ca700d468f3753aa14432d1b35b43ec6409f051fb6aa43a89607`.

| Window | UTC date range | Factory `TokenLaunched` | ETH-paired | Traded | Identical-math | Graduated identical-math |
|---|---|---:|---:|---:|---:|---:|
| Holdout (daily series) | 2026-09-13 to 2026-09-27 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Holdout (14-day locked total) | 2026-09-13 to 2026-09-27 | 181,768 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | 36,023 | `[PENDING_RPC_RUN]` |
| Main 24h companion slice | 2026-10-02 to 2026-10-03 | 5,767 | 4,628 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Main (daily series) | 2026-09-28 to 2026-10-12 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Main (14-day locked total) | 2026-09-28 to 2026-10-12 | 58,430 | 45,770 | 40,113 | 12,871 | 153 (held-out half) |

**Attribution rules and sample filters.** Attribution follows one deterministic rule per venue, pinned in code (`scripts/schema.sql`):
1. **Bonding curve:** trade actor is the event `recipient` field (the address receiving tokens on a buy or ETH on a sell), never `tx.from`, so router-relayed retail orders retain end-user attribution.
2. **Side-pool liquidity:** LP actor is `tx.from` fetched via `eth_getTransactionByHash`; the event `sender` is the shared `PositionManager` and identifies no individual actor.
3. **Graduated-pool swaps:** swap actor is `tx.from` for the same reason.
4. **Identical-math reading:** curve immutables are read directly via `eth_call` on each curve contract. The `TokenLaunched` event's second non-indexed data word, which an early draft treated as `graduationThreshold`, is zero for every ETH-quoted launch and is never trusted. Launches with `pairToken != 0x0000000000000000000000000000000000000000` are excluded from the ETH cohort.
5. **Contested-launch floor:** launches with fewer than three retail buyers are excluded from every test because factory output is dominated by unbought launches, making comparisons between chosen and completely untouched charts uninformative (Appendix L, Amendment 1).

**Dual-RPC provenance check.** Because a single RPC archive can conceal provider-specific log truncation or reorg-window discrepancies, v2 preregisters an independent dual-endpoint equality check at pin block `87,700,165` (`scripts/matching_alternatives.py --mode dual_rpc`), comparing the block hash plus a 10% block-sample audit of `TokenLaunched`, positive `ModifyLiquidity`, and `CurveCompleted` counts and the Keccak digest of sorted token addresses against a second Robinhood Chain 4663 endpoint. Status: `[PENDING_RPC_RUN]`. Confirmation depth for collectors must be recorded alongside the published SHA-256 digests of every collector output (the companion launch watcher used three confirmations; Kingmakers collector depth is pinned in `preregistration.md`).

**Table A. Sample funnel from factory emissions to matched risk-set pairs.** Unprinted intermediate counts from the raw 3.2 GB archive are marked `[PENDING_RPC_RUN]` rather than approximated.

| Funnel stage | Main window | Holdout window |
|---|---:|---:|
| Factory `TokenLaunched` logs | 58,430 | 181,768 |
| ETH-quoted (`pairToken == address(0)`) | 45,770 | `[PENDING_RPC_RUN]` |
| Traded on bonding curve (any curve event) | 40,113 | `[PENDING_RPC_RUN]` |
| Identical curve math (`1.68 / 100 / 200 / 4.2`) | 12,871 | 36,023 |
| Contested universe (`>= 3` retail buyers) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| First half (rig-building partition) | 22,885 (all ETH-quoted) | `[PENDING_RPC_RUN]` |
| Second half (held-out evaluation partition) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Treated launches in a risk-set window | 249 | 1,180 (frozen list); 788 (re-derived rule) |
| Treated graduations within 24 hours | 30 | 158 (frozen list); `[PENDING_RPC_RUN]` (re-derived) |
| Matched control launches used (1:1 without replacement) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

Collectors, analysis scripts, the definitions file with Amendments 1 through 5, and the frozen rig list with source hashes live in `staccDOTsol/the-book` (`kingmaker-test` branch) [5, 6]. Raw trade archives (3.2 GB for holdout curve trades) are excluded from git and regenerable from public Robinhood Chain 4663 RPC.

---

## 5. Design

### 5.1 Held-Out Split and Holdout Window

Main-window ETH-quoted launches are ordered chronologically. Rigs are identified exclusively from the first half (22,885 launches) and frozen; all main-window tests evaluate the held-out second half. The frozen 259-rig list, identical-math parameter key, and matching specification are then applied unchanged to the earlier holdout window. As a second out-of-sample replication, the frozen behavioral rule is re-applied inside the holdout: rigs are re-derived from the holdout's first half and evaluated on its second half.

### 5.2 Risk-Set Matching on the State Before the Rig Arrives

Rigs do not bless at random; they may arrive on charts that already have buyers or curve momentum. The empirical comparison therefore holds observed chart state fixed immediately before blessing via balanced risk-set matching [15].

Let the age grid after launch be `G = {1, 3, 5, 10, 15, 30, 60, 120, 240, 360, 720}` minutes, generating ten consecutive risk-set windows `(g, g']`.

- **Treated eligibility in `(g, g']`:** launch is identical-math, has its first frozen-rig positive side-pool add at timestamp `t*` in `(g, g']`, remains ungraduated at `g'`, and has at least three retail buyers by `g`.
- **Control eligibility at `g'`:** launch is identical-math, has no frozen-rig positive side-pool add on or before `g'`, remains ungraduated at `g'`, and has at least three retail buyers by `g`.
- **Baseline covariates (all measured at `g`, strictly before treatment in `(g, g']`):**
  1. `x1 = curve_progress(g) = (net ETH on curve at g) / 4.2`
  2. `x2 = retail_buyer_count(g)`
  3. `x3 = creator_spend(g)` (ETH spent by the launch creator on or before `g`; the 14 October 2026 revision replaced v1's 24-hour creator-buy covariate because 24-hour spending conditioned on post-treatment behavior [24]).
- **Matching rule:** within each window `(g, g']`, each treated launch is matched 1-to-1 without replacement to the nearest eligible control on `(x1, x2, x3)` by Mahalanobis distance computed from the pooled treated covariance matrix at `g`. Ties are broken by smaller `|x1_treated - x1_control|` and then by earlier launch timestamp. Any treated launch without an available control is dropped and counted in Table A. Candidate sets are generated by `scripts/match_riskset.sql`.
- **Outcome:** curve graduation (`CurveCompleted` or 4.2 ETH net curve reserve) strictly after `g'` and within 24 hours of launch. Treated-minus-control differences are pooled across all ten risk-set windows.

The 14 October 2026 revision additionally evaluates exact at-add matching with a 0.5 control-SD caliper on each covariate, prior-minute curve-progress momentum, a 60-second pre-add lead check, and same-UTC-launch-day matching. Table 1 does not restrict pairs to the same UTC launch day because the behavioral definition of a rig spans multiple launches across days; the same-day diagnostic is reported prominently in Section 6.3.

### 5.3 Inference

Because the same creators and rigs recur across launches, launches are not independent. Primary 95% confidence intervals and one-sided p-values come from 10,000 cluster-bootstrap resamples of matched treated-minus-control differences clustered on the treated launch's creator, using frozen PRNG seed `20261013` [17]. One-sided p-values equal the fraction of bootstrap resamples at or below zero.

Version 2.0.0 adds six preregistered inference diagnostics (`scripts/inference.py`, `scripts/drop_one_rig.py`, `scripts/matching_alternatives.py`; Table 11):
1. Two-sided p-values alongside one-sided p-values and Holm-Bonferroni family-wise adjustment across the three Table 1 tests [16].
2. Two-way Cameron-Gelbach-Miller max-SE clustering on `(creator, utc_day)` and `(creator, rig)`.
3. Wild cluster bootstrap with Rademacher weights clustered by creator.
4. Within-risk-set paired sign-flip randomization inference (10,000 permutations).
5. Rosenbaum sensitivity bounds (`Gamma` from 1.0 to 1.5) on discordant matched pairs to quantify how strong unobserved selection would need to be to overturn Table 1.
6. **Drop-one-rig sensitivity:** recomputing Table 1 without re-matching after removing each of the 259 frozen rigs individually, after removing the top ten rigs jointly, and after removing any verified resident wallet overlap from Join A. A cohort effect must not depend on a single address.

For the superseded checkpoint design (Section 6.5 and Appendix M), we retain the v1 creator-clustered intervals and Holm-adjusted p-values across checkpoints [16].

### 5.4 Drain Ledger and Conservation Identity

For the 153 held-out identical-math launches that graduated, we sum observed native-ETH and USDG principal flows by address group across four venues through cutoff block 87,700,165: bonding-curve trades in the first 24 hours, v4/v3 side-pool liquidity adds and removes, side-pool swaps, and graduated-pool swaps. Side-pool liquidity changes are converted to currency amounts with the exact Uniswap v4 range formula at the pool's `sqrtPriceX96` at that block:

```text
amount0 = L * (sqrtB - sqrtA) / (sqrtA * sqrtB)
amount1 = L * (sqrtB - sqrtA)
```

where `sqrtA = 1.0001^(tickLower / 2)` and `sqrtB = 1.0001^(tickUpper / 2)`.

Native ETH conservation across the 153 graduated launches satisfies the accounting identity:

```text
  (Curve buys - Curve sells) - Curve fees - Creator tax
+ (Graduated-pool buys - Graduated-pool sells) - Graduated-pool Pons hook fees
+ Side-pool net ETH
= Change in curve real reserves + Graduated-pool ETH principal + Unclaimed hook fees
```

As documented in a historical-block fork test in the companion record (`forensics/record/120-pons-hook-and-burst-universe.md`), a graduated Pons pool sets its Uniswap v4 core LP fee to zero while the Pons V2 Meme Hook collects post-swap trading fees (`pendingFees(ETH)` rose by `817,016,064,910,826` wei on a single signed swap while outside LP fee growth stayed zero). Graduated-pool hook fees are therefore a third explicit ETH charge distinct from curve fees (26.43 ETH) and creator tax (42.98 ETH). Because ERC-20 transfers, hook fees, off-chain hedges, and external venues are missing from the v1 event archive, the ledger closes neither group profit nor retail loss (Section 6.6).

---

## 6. Results

### 6.1 Who the Rigs Are

The frozen first-half rule yields **259 rigs**. Only 1,232 of 22,885 first-half launches (5.4%) received any side-pool liquidity within 24 hours of launch, so side-pool LP activity is selective. The three largest rigs added side-pool liquidity on 679, 661, and 448 first-half launches (1,788 rig-launch pairs across the top three alone, exceeding 1,232 unique launches because multiple rigs frequently add liquidity to the same launch). The ten largest rigs are externally owned accounts with between 649 and 66,020 transactions each. None is a Pons contract or fee recipient, and none of the 49 author-associated addresses screened in v1 is a rig. The actors are specific and persistent as addresses, not identified beyond their addresses.

**PositionManager non-fingerprint and fee-tier reconciliation (Join B).** All observed adds by the ten largest rigs went through the official Uniswap v4 `PositionManager` `0x58daec3116aae6D93017bAAea7749052E8a04fA7`, which is the default v4 LP execution path and not a coordination marker. Those ten wallets used no hook and set static pool fees. Among adds by those ten largest rigs on first-half launches, observed static fees ranged from **79% to 99%** of the Uniswap v4 maximum (`1,000,000` millionths, where 79% is `790,000` and 99% is `990,000`). Different companion files measure different populations and must not be conflated:
- *Kingmakers* Section 6.1 (79% to 99%): static fees on adds by the ten largest frozen rigs on first-half launches.
- `forensics/record/40-onchain-xgasdev.md` (70% to 98%): static fees on 59 to 65 side pools for a single launch, XGAS.DEV (26 September 2026).
- `forensics/record/90-high-fee-lp-screen.md` (at least 70% and below 100%): a 24-hour zero-hook birth screen (blocks 77,940,490 to 78,796,050), not restricted to rigs, finding 884 pools (612 token/USDG, 269 token/ETH, 3 other).
- `forensics/record/95-v4-fee-cutoff-sensitivity.md` (50%, 70%, 90%, 99% cutoffs): sensitivity of 30-minute range crossings (991, 884, 335, and 43 births; 78, 65, 12, and 2 crossings).

Table R2 preregisters the full static-fee histogram across all positive first-half adds by all 259 frozen rigs (`scripts/rig_fee_histogram.sql`). The 79% to 99% interval is a statement about ten wallets; it is neither the 24-hour screen cutoff nor the XGAS.DEV case study.

**Table R2. Static fee distribution of frozen-rig v4 side-pool adds in the main window first half (Join B).** Producer: `scripts/rig_fee_histogram.sql`.

| Static fee band (v4 millionths) | Adds | Distinct launches | Distinct rigs | Share of adds |
|---|---:|---:|---:|---:|
| Below 5% (`< 50,000`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| 5% to below 50% (`50,000` to `499,999`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| 50% to below 70% (`500,000` to `699,999`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| 70% to below 79% (`700,000` to `789,999`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| 79% to 99% (`790,000` to `990,000`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Above 99% (`> 990,000`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| **Total** | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | 259 | 100% |

**Companion resident EOAs versus the frozen 259 rigs (Join A).** Three externally owned addresses documented in the companion forensic record (`forensics/record/50-cluster.md`, expanded to verified 42-character addresses from `forensics/xgas_pools_classified.json`) are described as a multi-token presence layer: `0x3e6bc0ec610a0241e2c63362798885a7d387c99a` across 532 distinct tokens (894 pools, 869 `Initialize` calls, +2,713 net USDG), `0x7a62a31aa78c330a74d93b25ac7d376139fa4999` across 201 tokens (357 pools, 344 `Initialize` calls, +56 net USDG), and `0x62a4ec1fa3f770a13b425b48e0e31e4a5e98bf0c` across 22 tokens (29 pools, 24 `Initialize` calls, +241 net USDG), alongside two XGAS.DEV JIT counterparties `0x05783022615f76de7e887aed81307ae39206aa95` and `0x7af2fda13652abb00e02d1bc655fb3884498ac30`. Table R1 preregisters the exact crosswalk of all five verified addresses against the frozen 259 list and the 47 re-derived holdout rigs (`scripts/join_cluster_rigs.py`). Membership or non-membership is strictly a fact about the behavioral rule: the rig filter requires positive `ModifyLiquidity` adds sent directly as `tx.from` on at least five first-half launches within 24 hours, whereas the companion cluster record tracked pool-initialization footprint across a wider token set. The two filters need not return the same addresses, and non-membership would reflect differences in initialization versus liquidity-add sender or timing rather than contradiction.

**Table R1. Crosswalk of verified companion-record EOAs against frozen 259 and holdout 47 rig lists (Join A).** Full 42-character addresses verified from `forensics/xgas_pools_classified.json`. Producer: `scripts/join_cluster_rigs.py`.

| Verified 42-character address | Companion role | In frozen 259 | In holdout 47 | Cluster pools | Cluster tokens | Cluster net USDG |
|---|---|---|---:|---:|---:|---:|
| `0x3e6bc0ec610a0241e2c63362798885a7d387c99a` | Resident EOA | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | 894 | 532 | +2,713 |
| `0x7a62a31aa78c330a74d93b25ac7d376139fa4999` | Resident EOA | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | 357 | 201 | +56 |
| `0x62a4ec1fa3f770a13b425b48e0e31e4a5e98bf0c` | Resident EOA | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | 29 | 22 | +241 |
| `0x05783022615f76de7e887aed81307ae39206aa95` | XGAS JIT counterparty | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | n/a | n/a | n/a |
| `0x7af2fda13652abb00e02d1bc655fb3884498ac30` | XGAS JIT counterparty | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | n/a | n/a | n/a |

### 6.2 Blessed Charts Run

Table 1 reports the primary risk-set matching result. In the held-out second half of the main window, 249 identical-math launches were first blessed inside one of the ten risk-set windows. They graduated within 24 hours at 12.0% (30 of 249), compared with 5.6% for matched unblessed controls in the same curve state, with the same retail participation and creator buy, immediately before blessing. The creator-clustered 95% interval for the +6.4 percentage-point difference is `[1.6, 11.2]` (one-sided p = 0.004).

**Table 1. Rig liquidity and 24-hour graduation, matched on pre-blessing state (identical curve math).** Intervals and one-sided p-values from 10,000 creator-clustered bootstrap resamples (seed `20261013`). Distinct treated creator and active rig cluster counts are preregistered outputs of `scripts/inference.py`; if the 30 main-window graduations originate from fewer than 15 distinct creators, that concentration must be stated directly in this caption upon execution.

| Test | Treated | Treated grad. | Matched controls | Effect [95% CI] | One-sided p | Distinct creators | Rig clusters |
|---|---:|---:|---:|---|---:|---:|---:|
| Main window, held-out half, frozen rigs | 249 | 12.0% | 5.6% | +6.4 [1.6, 11.2] | 0.004 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Holdout window, frozen rig list | 1,180 | 13.4% | 10.0% | +3.4 [0.9, 6.0] | 0.003 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Holdout second half, rule re-applied | 788 | 12.7% | 7.6% | +5.1 [2.1, 8.1] | 0.0002 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

The association replicates out of sample in the untouched earlier holdout window, which emitted 3.11 times as many factory launches per day (Join C). Applying the frozen list of 259 rigs to the holdout produces 1,180 treated identical-math launches, which graduated at 13.4% (158 of 1,180) versus 10.0% for matched controls (+3.4 points [0.9, 6.0], p = 0.003). Re-applying the frozen behavioral rule inside the holdout's first half produces 47 rigs, 17 of which also appear on the frozen main-window list; their blessings in the holdout's second half raise graduation from 7.6% to 12.7% (+5.1 points [2.1, 8.1], p = 0.0002). Across all three tests the point gap ranges from +3.4 to +6.4 percentage points (a 1.34- to 2.14-fold increase in graduation rate), with the +3.4 holdout estimate serving as the conservative benchmark.

Tables B and C preregister the mandatory covariate-balance diagnostics and cluster-concentration counts for Table 1 (`scripts/matching_alternatives.py` and `scripts/inference.py`). Under our preregistered publication rule (`preregistration.md`), any covariate retaining `|SMD| > 0.25` after matching is flagged as inadequate balance in the main text, and any residual post-match imbalance on prior-minute progress quantifies the pre-treatment lead problem directly.

**Table B. Covariate balance at baseline `g` before and after risk-set matching.** Producer: `scripts/matching_alternatives.py --mode estimators`.

| Covariate measured at `g` | Treated mean (matched) | Control mean (matched) | SMD before match | SMD after match |
|---|---:|---:|---:|---:|
| `curve_progress` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| `retail_buyer_count` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| `creator_spend` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Prior-minute progress (60s lead) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

**Table C. Creator and rig cluster concentration across Table 1 samples.** Producer: `scripts/inference.py`.

| Quantity | Main held-out | Holdout frozen | Holdout re-derived |
|---|---:|---:|---:|
| Rigs identified in building half | 259 | 259 (frozen) | 47 |
| Treated launches | 249 | 1,180 | 788 |
| Distinct creators among treated | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Median treated launches per creator | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Max treated launches per creator | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Distinct rigs acting on treated | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Creators with exactly one treated launch | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

Table 2 disaggregates the pooled effect by the launch-age window in which the first rig liquidity add arrived. Most first blessings occur in the first ten minutes. In the holdout, where cell counts are large enough to inspect window by window, effects in the 1 to 3, 3 to 5, 5 to 10, and 10 to 15 minute windows are small or near zero (+1.1, +4.3, -0.7, and -1.1 percentage points), whereas every window between 15 minutes and 12 hours is positive, ranging from +5.6 to +15.4 percentage points. The pooled holdout effect of +3.4 points is therefore not an immediate-first-minutes effect; it is concentrated in the 15-minute to 12-hour windows. The main window holds too few launches per cell to read individual windows reliably. No window in either sample is reliably negative.

**Table 2. Risk-set results by age window of first rig liquidity add.** Effect is treated minus matched-control graduation rate (in probability units; multiply by 100 for percentage points).

| Window (min after launch) | Main treated | Main grad. | Main effect | Holdout treated | Holdout grad. | Holdout effect |
|---|---:|---:|---:|---:|---:|---:|
| 1 to 3 | 70 | 9 | +0.043 | 279 | 34 | +0.011 |
| 3 to 5 | 20 | 5 | +0.200 | 278 | 28 | +0.043 |
| 5 to 10 | 53 | 4 | +0.038 | 272 | 34 | -0.007 |
| 10 to 15 | 19 | 3 | +0.158 | 93 | 17 | -0.011 |
| 15 to 30 | 39 | 5 | 0.000 | 128 | 28 | +0.117 |
| 30 to 60 | 18 | 0 | 0.000 | 65 | 7 | +0.092 |
| 60 to 120 | 9 | 2 | +0.222 | 26 | 5 | +0.154 |
| 120 to 240 | 11 | 2 | +0.182 | 18 | 3 | +0.056 |
| 240 to 360 | 4 | 0 | 0.000 | 9 | 1 | +0.111 |
| 360 to 720 | 6 | 0 | 0.000 | 12 | 1 | +0.083 |
| **Pooled** | **249** | **30** | **+0.064** | **1,180** | **158** | **+0.034** |

*Note on timing:* Effects in the 1 to 3 and 3 to 5 minute windows on the holdout are small. The pooled holdout effect of +3.4 percentage points is therefore not an immediate-first-minutes effect; it is a 15-minute to 12-hour effect. The main window cannot read individual windows reliably. No window in either sample is reliably negative.

**Cutoff sensitivity (Table D) and rig-list turnover.** The main-window result does not hinge on the five-launch cutoff. Table D promotes the v1 cutoff sensitivity checks to a structured table (with the full `{3, 4, 5, 6, 8, 10}` grid expanded in Table 10). Setting the cutoff at three first-half launches yields 571 rigs and +6.6 points; setting it at ten launches yields 63 rigs and +6.4 points.

**Table D. Sensitivity of the main-window risk-set estimate to the rig-definition cutoff (locked v1 values).**

| First-half launch cutoff | Identified rigs | Main-window effect (pts) | 95% creator-clustered CI | One-sided p |
|---|---:|---:|---|---:|
| 3 launches | 571 | +6.6 | [1.9, 11.2] | 0.004 |
| 5 launches (frozen) | 259 | +6.4 | [1.6, 11.2] | 0.004 |
| 10 launches | 63 | +6.4 | [1.3, 11.5] | 0.007 |

Between the main window (259 rigs) and the holdout first half (47 re-derived rigs), 17 addresses overlap. That overlap equals a Jaccard similarity of `17 / (259 + 47 - 17) = 17 / 289 = 0.0588` against the union, and `17 / 47 = 0.362` (36.2%) of the holdout re-derived list appearing on the frozen main-window list. This turnover reflects what the rule measures: the rule is a behavioral filter, not a static roster of a fixed enterprise. A wallet active on five launches in September need not meet that threshold in October, and vice versa. The replication is of the behavioral rule as well as the frozen names: the frozen-list holdout test (old names on earlier launches) yields +3.4 points, and the re-derived test (new names under the frozen rule) yields +5.1 points. Both travel; neither is a census of a cartel.

### 6.3 What the Revision Identifies

On 14 October 2026, before running the diagnostics in this subsection, we recorded a revision [24]. It retains the frozen rig list and the four-parameter cohort, replaces the 24-hour creator-buy covariate with creator spending already observed at baseline `g` (eliminating post-treatment conditioning), rematches at the exact timestamp of the first rig add with a 0.5 control-SD caliper on each covariate, tests adding prior-minute momentum, repeats the match inside the same UTC launch day, and runs a 60-second lead check moving the baseline back one minute to ask whether charts about to be blessed are already outperforming their matches. All intervals use the same 10,000-resample creator-clustered bootstrap as Table 1.

Repairing the post-treatment creator-buy leak preserves the pooled risk-set gap: with creator spending measured strictly before the window, the main-window difference is +7.6 points, the frozen-list holdout is +3.6 points, and the re-derived holdout is +4.6 points. Matching at the exact timestamp of the first add with a 0.5 SD caliper yields +2.3 points on the frozen-list holdout (1,327 pairs, 14.3% versus 12.0%, 95% CI `[0.1, 4.7]`), +3.8 points on the re-derived holdout (858 pairs, `[0.9, 6.9]`), and +4.6 points on the main window (216 pairs, 11.6% versus 6.9%), where the main-window interval includes zero (`[-0.5, 10.0]`). Adding prior-minute curve momentum yields +4.6 `[-2.8, 12.0]` on the main window, +3.4 `[0.8, 6.0]` on the frozen-list holdout, and +3.5 `[0.0, 7.3]` on the re-derived holdout.

**Table 3. Recorded revision of 14 October 2026.** Differences are treated minus matched control. Graduation rows are in percentage points; the lead row is in curve-progress units (fraction of the 4.2 ETH graduation threshold) over the prior 60 seconds. All 95% intervals are creator-clustered (10,000 resamples).

| Diagnostic check | Main, frozen list | Holdout, frozen list | Holdout, rule re-applied |
|---|---|---|---|
| At the add, 0.5 SD caliper | +4.6 [-0.5, 10.0] (216 pairs) | +2.3 [0.1, 4.7] (1,327 pairs) | +3.8 [0.9, 6.9] (858 pairs) |
| At the add + prior-minute momentum | +4.6 [-2.8, 12.0] | +3.4 [0.8, 6.0] | +3.5 [0.0, 7.3] |
| Same UTC launch day | -1.5 [-7.5, 4.5] (133 pairs) | +0.4 [-1.9, 2.8] (984 pairs) | +2.0 [-1.4, 5.5] (553 pairs) |
| Lead: curve progress in prior 60 seconds | +0.029 [0.009, 0.049] (190 pairs) | +0.009 [-0.005, 0.023] | +0.079 [0.058, 0.101] |

**Lead check as a primary identification fact.** The lead check is an identification fact, not a robustness footnote. In the 60 seconds before the rig add, blessed charts on the main window gain 0.029 more curve progress than their matched controls (190 pairs, 95% CI `[0.009, 0.049]`, roughly 0.12 ETH on a 4.2 ETH graduation threshold). On the re-derived holdout the lead is +0.079 (`[0.058, 0.101]`). On the frozen-list holdout the lead is +0.009 (`[-0.005, 0.023]`), spanning zero. Two of three lead intervals exclude zero. A chart that is already accelerating in the prior minute is a chart whose subsequent graduation probability would be higher even without the rig add. Matching on the level of curve progress at `g` does not match on its first derivative. The graduation gaps in Table 1 are therefore associations conditional on pre-touch observed state, not proof that rig liquidity, as opposed to rig selection on short-horizon momentum or unobserved off-chain attention, generated the entire 3.4 to 6.4 percentage-point gap.

**Same-day null as a scope boundary.** Same-UTC-day matched pairs give -1.5 points on the main window (133 pairs, `[-7.5, 4.5]`), +0.4 points on the frozen-list holdout (984 pairs, `[-1.9, 2.8]`), and +2.0 points on the re-derived holdout (553 pairs, `[-1.4, 5.5]`). None of those three intervals excludes zero. A rig is defined across multiple launches spanning multiple days; forcing matches inside the same UTC launch day selects a non-representative slice of blessings and removes the cross-day variation on which the rig definition operates. We report the same-day row prominently so no reader can claim it was hidden, while noting what it bounds: the same-day null is evidence that the empirical variation identified by the rig rule lives across days rather than solely within a single UTC day. A hypothetical actor that blessed only one launch per day would not be identified by this design. Table 1 remains the test of the frozen rule; the positive lead checks in two of three samples are the primary reason Table 1 is not described as an unconfounded causal estimate.

### 6.4 Other Charts (Unmatched Comparison)

Unmatched, the raw contrast is far larger. In the holdout window, identical-math launches with at least three retail buyers that a frozen rig blessed by 10 minutes graduated at 9.1%, versus 0.96% for unblessed launches (Fisher exact `p < 10^-46`); at six hours the rates are 2.1% versus 0.07%. In the main window at six hours, 8 of 238 blessed launches graduated versus 0 of 2,808 unblessed launches. Most of this raw gap reflects where rigs choose to arrive: blessed charts are already further along the bonding curve when touched. The matched differences in Table 1 represent what remains after conditioning on pre-blessing curve progress, retail buyer count, and creator spend. Unblessed charts in the same state do sometimes graduate (5.6% to 10.0%); blessed charts graduate 1.34 to 2.14 times as often.

### 6.5 The Superseded Checkpoint Design

Prior to adopting risk-set matching, we compared charts blessed by fixed checkpoints (10 minutes, 1 hour, 6 hours) against unblessed charts matched on curve progress at the checkpoint. In the main window that design yielded +8.3 points at 10 minutes (creator-clustered 95% CI `[3.2, 14.0]`, Holm-adjusted p = 0.002), -0.9 points at 1 hour (`[-4.5, 2.7]`, p = 0.76), and +3.4 points at 6 hours (Holm p = 0.0006), while moving across checkpoints in the holdout. Because curve progress at a fixed checkpoint is measured after the rig's first add, conditioning on it subtracts post-treatment buyer inflow driven by the add itself. We recorded Amendment 5 replacing checkpoint matching with risk-set matching before running the corrected estimator and report the full superseded checkpoint table in Appendix M (Table 5).

### 6.6 Who Pays: Observed Flow Identity and Why Retail Loss Is Not Identified

Proposition (3) concerns observed on-chain flow, not a simulated closed-book exit. Table 4 sums observed native-ETH and USDG event principal across the 153 held-out identical-math launches that graduated, covering bonding-curve trades in the first 24 hours plus side-pool and graduated-pool events through cutoff block 87,700,165 [24]. Groups are address partitions. "Low-frequency residual" denotes every address that is not the creator, not a frozen rig, not on the frozen early-buyer list, and not a high-frequency wallet active on more than ten launches.

**Table 4. Observed event principal and native-ETH conservation identity on 153 graduated held-out launches (cutoff block 87,700,165).** Native ETH and USDG are not converted into each other. Negative token balances represent missing ERC-20 transfer inventory, not measured short sales.

| Address group or accounting identity | Native ETH | USDG |
|---|---:|---:|
| Rigs (all four venues) | +10.67 | -43,223 |
| *of which, bonding curve* | -0.20 | not reported |
| *of which, graduated-pool swaps* | +11.62 | not reported |
| Low-frequency residual | -196.80 | -63,815 |
| High-frequency wallets | -140.72 | +49,617 |
| Early-buyer list | -48.14 | +0.3 |
| Creators, trading | -68.23 | not reported |
| **Sum of the five reported address groups (arithmetic identity)** | **-443.22** | not summed |
| Graduated-pool ETH principal held at cutoff | +372.70 | n/a |
| Curve fees | +26.43 | n/a |
| Creator tax | +42.98 | n/a |
| **Curve fees plus creator tax** | **+69.41** | n/a |
| **Total accounted ETH sinks (pool principal + curve fees + tax)** | **+442.11** | n/a |
| Graduated-pool Pons hook fees (`pendingFees(ETH)`) | `[PENDING_RPC_RUN]` (omitted in v1) | n/a |
| **Unallocated native-ETH conservation residual (`-443.22 + 442.11`)** | **-1.11** (split pending hook-fee run) | `[PENDING_RPC_RUN]` |

Rig bonding-curve flow is -0.20 ETH: the ETH paid by other traders on the curve does not accrue as rig curve profit. Across all four venues, rig native-ETH flow is +10.67 ETH (driven mainly by +11.62 ETH in graduated-pool swaps) and rig USDG flow is -43,223 USDG; those two currencies are not netted and do not form a closed profit-and-loss statement. Summing all five reported address groups yields -443.22 ETH, which reconciles to within 1.11 ETH of the +442.11 ETH sitting in graduated-pool principal (+372.70 ETH), curve fees (+26.43 ETH), and creator tax (+42.98 ETH), with graduated-pool Pons hook fees accounting for a missing third charge to be separated in `[PENDING_RPC_RUN]`.

An earlier draft simulated liquidating each group's residual token balances into the graduated pools and reported non-bot traders at -42 to -161 ETH. That simulated range is neither a point estimate nor a ceiling. It treated partial event-level token flows as closed holdings and simulated one group's exit as though every other group's inventory were fixed. ERC-20 transfers, graduated-pool hook fees, off-chain hedges, and external venues are absent from the archive, and tokens still marked against these pools are worth several times the 372.70 ETH of principal residing in them (Table E). **Retail loss is not identified by this archive.** We do not report a closed dollar or ETH figure for what retail lost. Negative token balances are missing inventory, not short sales; we do not add native ETH and USDG, and we do not multiply unclosed token balances by a mid price to declare a loss.

In the first 24 hours, rig side-pool positions deposited 145.3 ETH of value, absorbed tokens, and lost 3.7% of value after 4.5 ETH of collected fees. That is a position-level observation, not a finding of delta neutrality; establishing delta neutrality would require external hedges and transfers absent from these logs. The author's separate demonstrations in the operations archive (`DEMO.md`, `REVELATIONS.md`) are theatrical reproductions kept completely outside every estimator and ledger in this paper. At block 87,700,165, the graduated pools still hold 372.70 ETH, and the archive cannot close any group's book.

**Table E. Missing inputs and their effect on Table 4 and retail-loss identification.**

| Missing input | Effect on Table 4 ledger | Effect on retail-loss claim |
|---|---|---|
| ERC-20 `Transfer` logs | Negative token balances reflect missing inventory | Retail loss is not identified |
| Pons hook fees on graduated pools | Absent from address-group ETH and drives unallocated -1.11 ETH residual | Retail loss is not identified |
| Off-chain or CEX hedges | Absent | Delta neutrality untestable |
| External DEX or OTC venues | Absent | Closed P&L impossible |
| Residual token marks vs 372.70 ETH pool reserves | Marked tokens exceed pool ETH by multiples | Simulated exit is not a finite ceiling |

### 6.7 Author Firewall and Companion Case Studies

#### 6.7.1 Author Firewall and Contamination Sensitivity

The author operated launch and liquidity tooling on Robinhood Chain 4663 during parts of the study period, including a hookless launch-cursor keeper (`the-book-q-keeper`) deployed on 3 October 2026 inside the main window. Operational source code and private self-experiments are quarantined outside the public cold evidentiary record (`BOUNDARY.md` in the companion repository) and are never treated as evidence of third-party structure.

Because the v1 statement ("none of the 49 author-associated addresses is a rig") did not enumerate the October 2026 keeper deployment addresses, v2 defines the explicit **author firewall set `F`** combining the ten published author/keeper addresses verified from `REVELATIONS.md`, `JESTER4.md`, and `live-deployment.md` with the 49 v1 author addresses (`scripts/author_firewall.py`, case-insensitive matching on 20-byte addresses):

| Firewall label | Verified 42-character address |
|---|---|
| `staccoverflow.eth` / Q owner / fee beneficiary | `0x26E8134eCC3af5cCE32f34B03E7BD2f318B25158` |
| Price configurator | `0xA52dA6820d7289AB4673d86B82f89f9DB7c0957f` |
| Exit configurator | `0x4F9543Ea44Fa2F925d7C74F3367711B5894708D6` |
| Hookless LP executor | `0x42287032A1994A77CAf22C2A3e7eAa98fd05A315` |
| Corrected Q token | `0x623B5374c4CB838DA24EE9F48F08664337936a06` |
| Orchestrator V7 | `0x895887AB3C8B93D5A087A1DD8c9756b56Dc9ffC0` |
| JESTER token | `0x2fC40cad97217ed3C2fdf911fAA6Aa3F503BFDD5` |
| JESTER4 token | `0xF23B20B7db023Ca94f1274927fBF9FF64AA6EC76` |
| JESTER4 curve | `0xc4717d9d0a88a73D2ea697B2534Be0c83DA9BF3d` |
| JESTER Pons curve | `0x261654f35fd7B4B7f9EDaf400a8C8924584da578` |
| Additional 49 v1 author-associated addresses | `[PENDING_RPC_RUN: load 49-address JSON from branch kingmaker-test into author_firewall.py]` |

Five preregistered firewall tests must run on the final collector archive before v2 is cited (`scripts/author_firewall.py`):
1. **Test 1:** Verify `F intersect frozen_259 == empty` (`[PENDING_RPC_RUN]` on combined set; v1 reported `0` for the 49-address screen).
2. **Test 2:** Verify `F intersect frozen_early_buyers == empty` (`[PENDING_RPC_RUN]` on combined set; v1 reported `0` for the 49-address screen).
3. **Test 3:** Verify `F intersect Table_4_HF_wallets == empty`, or recompute Table 4 excluding `F` (`[PENDING_RPC_RUN]`).
4. **Test 4:** Drop the six author-associated main-window launches (five created by an author address and one appearing in author records) from both treated and control pools and re-estimate Table 1 (`[PENDING_RPC_RUN]`).
5. **Test 5 (Executor log recursion):** Although the 3 October 2026 19:29 UTC runtime snapshot recorded `successfulExecutorSteps() == 0` for the corrected Q keeper, a point-in-time snapshot is not an audit. Test 5 recurses all positive `ModifyLiquidity` events sent by `0x42287032A1994A77CAf22C2A3e7eAa98fd05A315` through cutoff block `87,700,165` (`[PENDING_RPC_RUN]`). If distinct launches within 24 hours reach five or more in either half, the executor meets this paper's own rig definition and must be disclosed in the opening paragraph; if zero through the cutoff, that zero count is reported directly.

#### 6.7.2 Case Studies, Not Extra Treated Units (Join D)

Two Robinhood Chain 4663 launches falling inside our study windows are documented at transaction-level granularity in the companion forensic record:

- **XGAS.DEV (`0x006D2D9e65f847e8B5f5053C9eb3a7824ec7dFa3`):** Launched 26 September 2026 (~04:59 UTC), inside the holdout window (`forensics/record/40-onchain-xgasdev.md`). The forensic archive records 17,566 ETH-pool swaps between 04:59 and 17:35 UTC, 59 classified permissionless v4 pools in `xgas_pools_classified.json` (59 to 65 cited across narrative notes), static fees of 70% to 98% on side pools, a first bot pool `Initialize` at 05:31 UTC (32 minutes post-launch, 9.8% fee, by `0x3e6bc0ec610a0241e2c63362798885a7d387c99a`), an empty-pool `Initialize` ladder that walked a sibling USDG pool's quoted price roughly 17 times (05:26 to 06:45 UTC) with zero tokens deposited, same-wallet JIT add/remove sequences within one or a few blocks, and a recurring 19.92 USDG side payment per fill. Across their broader token footprints (532, 201, and 22 distinct tokens), the three resident EOAs recorded near-zero net USDG per token (+2,713, +56, and +241 USDG total).
- **LAUNCH (`0x6c7c3113bfa9eef3e716a4912d9b0dc47aefe796`):** Recorded on 3 October 2026 UTC, inside the main window (`forensics/record/60-launch-replay.md`). Its initial v4 pool appeared at 01:30:53 UTC with a zero fee; the first static high-fee pool (#2, 98.9999% fee) appeared at 01:32:00 UTC and transferred only `0.021960` USDG and `4,391.624` LAUNCH (about `$0.043920` at that pool's quoted ratio). Critically, all eight selected third-party verified market prints of at least `$4` executed on the zero-fee base pool rather than the high-fee side pools.
- **24-hour zero-hook firehose screen (`forensics/record/90-high-fee-lp-screen.md` and `95-v4-fee-cutoff-sensitivity.md`):** Over blocks 77,940,490 to 78,796,050, 884 newly born zero-hook pools set static fees of at least 70% and below 100% (612 USDG-paired, 269 ETH-paired, 3 other), with 880 legal adjacent one-tick quote-only bands; 666 had zero swaps within 30 minutes, 149 swapped without crossing the exact `sqrtPriceX96` band boundary, and 65 crossed into the interior (dropping to 59 at block +2 and 56 at block +5/+10). Across static-fee cutoffs of 50%, 70%, 90%, and 99%, zero-hook births numbered 991, 884, 335, and 43, with 30-minute interior crossings of 78, 65, 12, and 2.

These launches and screens provide transaction-level mechanism context. They are **not** extra treated observations in Table 1. The risk-set algorithm encountered XGAS.DEV or LAUNCH, if they satisfied identical-math and contested eligibility, solely as ordinary risk-set observations. Initializing empty pools does not by itself satisfy the positive-liquidity rig rule, and a retail trade printing on a zero-fee base pool does not imply execution through a 70% to 98% fee trap. Section 6.8 specifies the routing replay that separates quoting layers from executed retail fills.

### 6.8 Liquidity Slices and Aggregator Routing Simulation

The treatment indicator in Table 1 pools every positive side-pool add by a frozen rig. That composite bundles distinct market-microstructure operations documented in Section 6.7.2: empty `Initialize` calls with no deposited tokens (`empty_init`), single-sided quote-only adds (`quote_only`), two-sided adds (`two_sided`), just-in-time adds withdrawn by the same sender in the same or next block (`jit`), and persistent adds not removed within one block (`standing`). Using exact Uniswap v4 range math at the add block (`StateView` `0xF3334192D15450CdD385c8B70e03f9A6bD9E673b`, implemented in `scripts/classify_adds.py`), Table 10 preregisters separate Table 1 re-estimations for each slice while keeping the control universe fixed. If the `jit` or `quote_only` slice reproduces the gap while standing depth does not, the mechanism points toward quoting, routing visibility, or attention rather than durable execution depth.

Separately, to test whether retail orders actually execute inside 70% to 99% fee pools (given the prior from `60-launch-replay.md` that 8 of 8 verified LAUNCH prints routed through the zero-fee base pool), `scripts/simulate_retail_routes.py` replays `$10`, `$100`, and `$1,000` ETH-to-token and token-to-ETH trades across all 153 graduated held-out launches at both the blessing block and the graduation block through Uniswap v4 `Quoter` (`0x8Dc178eFB8111BB0973Dd9d722ebeFF267c98F94`) and best 1-hop/2-hop paths available to OKX `DexRouter` (`0x6e2a35a7ad683cf634d91492d73bb7ff774c6919`).

**Table 8. Simulated retail aggregator routing shares across the 153 graduated held-out launches.** Producer: `scripts/simulate_retail_routes.py`.

| Order size (USD) | Rig fee `>= 70%` at blessing block | Rig fee `>= 70%` at graduation block | Overall share into rig fee `>= 70%` | Overall share into any fee `>= 70%` | Share into zero-fee Pons pool |
|---:|---:|---:|---:|---:|---:|
| $10 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| $100 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| $1,000 | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

**Pre-committed interpretation rules (frozen in `preregistration.md`):**
- If the share routed into rig pools with fee `>= 70%` is **below 5% at all three sizes**, simulated retail does not reach the high-fee traps; the 70% to 98% tiers operate as a quoting layer, and Table 1 is not a fee-trap estimate.
- If the share sits between **5% and 30%** and rises with order size, larger orders face growing exposure to thin high-fee pools, establishing a size-dependent routing margin rather than a uniform 98% haircut.
- If the share exceeds **30% at $100**, the high-fee traps are live on simulated retail routes, while overall retail loss remains not identified by this archive due to missing transfers and hedges.

### 6.9 Preregistered Placebos, Dose, Horizons, Matching Alternatives, and Inference Checks

Every check in Tables 9, 10, and 11 is frozen in `preregistration.md` and reuses the unchanged Section 5.2 risk-set matcher (`scripts/placebo.py`, `scripts/inference.py`, `scripts/drop_one_rig.py`, `scripts/matching_alternatives.py`). Cells requiring the raw 3.2 GB event-level RPC parquet archive are marked `[PENDING_RPC_RUN]` so zero unverified numbers enter this manuscript.

**Table 9. Preregistered placebo, sham-timing, donut, and negative-control battery.** Producer: `scripts/placebo.py` (200 placebo draws, seed `20261014`). Kill rules: if sham `+24h` timing yields a positive gap comparable to Table 1, Table 1 reflects momentum; if post-graduation adds yield positive control gaps, the matcher selects winners.

| Diagnostic check | Main effect (pts) | Holdout frozen effect (pts) | 200-draw placebo 95% band |
|---|---:|---:|---|
| Real blessing (Table 1, locked) | +6.4 [1.6, 11.2] | +3.4 [0.9, 6.0] | not applicable |
| Placebo rigs (259 non-rig LP actors, tx-count matched) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Sham `+24h` timing shift (outcome stays 24h from launch) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | not applicable |
| Post-graduation adds (first rig add after `CurveCompleted`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | not applicable |
| 5-minute donut hole (drop treated & controls with `age < 5m`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | not applicable |
| Negative control (different identical-math launch, same creator/week) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | not applicable |

**Table 10. Dose response, rig cutoff grid, graduation horizon grid, and liquidity-slice decomposition.** Locked v1 values are retained verbatim; preregistered extensions are backed by `scripts/matching_alternatives.py` and `scripts/classify_adds.py`.

| Panel | Slice or parameter | Main effect (pts) | Holdout frozen effect (pts) |
|---|---|---:|---:|
| Dose | 1 distinct frozen rig within 24h | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Dose | 2 distinct frozen rigs within 24h | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Dose | 3 or more distinct frozen rigs within 24h | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Cutoff | 3 first-half launches (571 rigs) | +6.6 [1.9, 11.2] (locked) | `[PENDING_RPC_RUN]` |
| Cutoff | 4 first-half launches | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Cutoff | 5 first-half launches (259 rigs, frozen) | +6.4 [1.6, 11.2] (locked) | +3.4 [0.9, 6.0] (locked) |
| Cutoff | 6 first-half launches | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Cutoff | 8 first-half launches | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Cutoff | 10 first-half launches (63 rigs) | +6.4 [1.3, 11.5] (locked) | `[PENDING_RPC_RUN]` |
| Horizon | 6 hours from launch | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Horizon | 12 hours from launch | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Horizon | 24 hours from launch (frozen) | +6.4 [1.6, 11.2] (locked) | +3.4 [0.9, 6.0] (locked) |
| Horizon | 48 hours from launch | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Horizon | 168 hours from launch | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Slice | `empty_init` (Initialize only, zero add in tx) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Slice | `quote_only` (single-sided quote add) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Slice | `two_sided` (both currencies nonzero) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Slice | `jit` (same sender removes in block `b` or `b+1`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Slice | `standing` (positive add, not `jit`) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

**Table 11. Alternative inference, drop-one-rig sensitivity, and matching-estimator robustness.** Producers: `scripts/inference.py`, `scripts/drop_one_rig.py`, `scripts/matching_alternatives.py`. A result losing significance under two-way clustering or flipping sign across CEM, propensity score, and discrete-time hazard is reported transparently without altering the baseline specification.

| Specification | Main, frozen list | Holdout, frozen list | Holdout, rule re-applied |
|---|---|---|---|
| Creator-clustered bootstrap (Table 1 baseline, locked) | +6.4 [1.6, 11.2], p = 0.004 | +3.4 [0.9, 6.0], p = 0.003 | +5.1 [2.1, 8.1], p = 0.0002 |
| Two-way creator-by-UTC-day (CGM max-SE) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Two-way creator-by-rig (CGM max-SE) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Wild cluster bootstrap (Rademacher, creator) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Paired within-risk-set sign-flip (10,000 draws) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Holm-Bonferroni adjusted p across Table 1 family | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Drop-one-rig min/max effect (259 deletions) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Drop top 10 rigs jointly | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Coarsened Exact Matching (20 progress bins) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Propensity score matching (0.2 SD caliper) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Discrete-time logistic hazard (window FE, creator-clustered) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |
| Rosenbaum sensitivity bound (`Gamma` where p > 0.05) | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` | `[PENDING_RPC_RUN]` |

### 6.10 Solana `pumpfun_shape_scores.json`: Descriptive Calibration, Not a Second Test

The companion archive includes a separate Solana dataset (`forensics/pumpfun_shape_scores.json`, SHA-256 `776f0a0814913e3c19f077a55101e5773b7034c8463a9ee37dd1a96269a68cf0`, 53,104 bytes) scoring **201** Solana pump.fun tokens (201 unique mints) across eight numeric fields: `total_pools`, `burst10m` (pools born inside a 10-minute burst), `zero_liq_pools`, `ladder_spread`, `main_liq`, `main_vol_share`, `side_vol_max`, and `mcap`. This subsection is strictly a **descriptive calibration**, not a second causal estimator. No Solana token enters Table 1, Table 2, Table 3, or Table 4, and we make no causal claim that Solana pump.fun graduation is driven by Pons-style rigs.

Two headline counts are directly verified against the raw JSON: **199 of 201 tokens (99.00%)** carry at least one zero-liquidity pool (only `arc`, mint `61V8vBaqAGMpgDQi4JcAwo1dmBGHsyhzodcPqnEVpump`, and `WADDLESLIV`, mint `CgozZUAkJXYYBEiCmbeECxkQzVihahtncDho7pX9pump`, have `zero_liq_pools == 0`), and **125 of 201 tokens (62.19%)** show `burst10m >= 2` (with 76 of 201, or 37.81%, at `burst10m == 1`). Those raw prevalence rates are essential calibration context; they are **not** 199 XGAS-style rigs.

The modal shape inside the 201-token file is a **twin-pool dust template** (exemplified by the first `WSOS` row, mint `8TC93eg35bVJShh7CAcoXNhDCKWnmsdLN39z9Ywkpump`: `total_pools = 2`, `burst10m = 2`, `zero_liq_pools = 1`, `ladder_spread = 1`, `main_vol_share = 0.991`, `side_vol_max = 10,377`). Under the strict rule (`total_pools == 2`, `burst10m == 2`, `zero_liq_pools == 1`, `ladder_spread == 1`, `side_vol_max` between `8,000` and `15,000`, `main_vol_share >= 0.90`), **59 of 201 tokens (29.35%)** match this exact twin-pool template (72 of 201 match when omitting the `main_vol_share` floor, and 75 of 201 have `total_pools == 2` overall). That template represents a routine indexing or baseline presence layer where nearly all trading remains concentrated in the main pool (median `main_vol_share = 0.954`, median `side_vol_max = 10,249`), analogous to a single quote-only `Initialize` rather than a 59-to-65-pool XGAS.DEV ladder or the 259-wallet frozen Robinhood Chain rig cohort. At the opposite extreme, established large-cap markets such as `PUMP` (mint `pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn`, `total_pools = 16,128`, `burst10m = 1`, `zero_liq_pools = 3`, `main_liq = 23,142,604`, `main_vol_share = 0.175`, `side_vol_max = 5,067,395`, `mcap = 1,838,971,876`) accumulate thousands of pools organically over time rather than through a launch-moment high-fee ladder.

Table S1 reports the exact verified `[RUN]` cohort stratification computed directly from `pumpfun_shape_scores.json` via the companion reproducibility script (`scripts/calibrate_pumpfun.py`, verified output `outputs/pumpfun_calibration_results.json`):

**Table S1. Verified descriptive cohort calibration of Solana `pumpfun_shape_scores.json` (n = 201).** Strictly descriptive; zero Solana rows enter Robinhood Chain 4663 estimators. Every cell verified 1-to-1 against `pumpfun_calibration_results.json` and raw `pumpfun_shape_scores.json`.

| Cohort | n | Share of 201 | Median `total_pools` | Median `burst10m` | Median `zero_liq_pools` | Median `main_vol_share` | Median `side_vol_max` | Analytical reading |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| All scored tokens | 201 | 100.00% | 10.0 | 2.0 | 5.0 | 0.945 | 9,947.0 | Full scored Solana snapshot (mean `tp = 207.59`, p90 `svm = 117,805`) |
| Twin-pool template (`tp=2, b10=2, zlp=1, ls=1, svm 8k to 15k, mvs>=0.90`) | 59 | 29.35% | 2.0 | 2.0 | 1.0 | 0.954 | 10,249.0 | Modal dust presence template, not an XGAS rig |
| Main-pool dominated (`main_vol_share >= 0.99`) | 34 | 16.92% | 12.0 | 1.0 | 9.5 | 1.000 | 0.5 | Extra pools carry negligible share of volume |
| Material side volume (`svm >= 100k` or `mvs <= 0.50 & tp >= 5`) | 31 | 15.42% | 200.0 | 1.0 | 31.0 | 0.475 | 303,982.0 | Genuine multi-venue or non-trivial side-pool flow |
| XGAS-analog screen (`tp>=10, zlp>=5, b10>=3, svm>=10k`) | 11 | 5.47% | 118.0 | 3.0 | 52.0 | 0.640 | 32,672.0 | Only subset combining multi-pool burst, zero-liq count, and `>= 10k` side volume |
| Aged majors (`mcap >= 50M`) | 11 | 5.47% | 389.0 | 1.0 | 11.0 | 0.955 | 10,377.0 | Established high-mcap tokens, not launch-moment XGAS |
| Burst-heavy (`burst10m >= 5`) | 7 | 3.48% | 61.0 | 6.0 | 52.0 | 0.633 | 32,672.0 | Highest 10-minute pool birth bursts (`Verse` `b10=15`, `RKC` `b10=9`) |

**Verified `xgas_analog` membership, rank correlations, and false-positive screening.** Exactly **11 of 201 tokens (5.47%)** satisfy all four XGAS-analog criteria (`total_pools >= 10`, `zero_liq_pools >= 5`, `burst10m >= 3`, `side_vol_max >= 10,000`): `jellyjelly`, `e/acc`, `CALI`, `TBB`, `CLAW`, `BOBO`, `COLLECT`, `KET`, `Percolator`, `baton`, and `RKC`. Tokens with large total pools or volume that fail one or more launch-burst criteria are excluded by the exact screen: for example, `PAID` has `zero_liq_pools = 1`, `Verse` has `side_vol_max = 20`, high-pool majors (`mcap >= 50M`) such as `PUMP`, `Fartcoin`, `ANSEM`, and `CATE` (mint `Ai66LHZG9MCzg1WKdawwqduVAXpNDUuV8M3uyq5ppump`, `total_pools = 1,440`, distinct from the separate two-pool `CATE` mint `wpWU8ZB7Z1J4x2trJwzACetcJZtBv7psxarX7MHpump`, `total_pools = 2`, `burst10m = 2`) as well as sub-50M high-pool tokens such as `TROLL` (`mcap = 49,309,650`) and `neet` (`mcap = 44,307,185`) all have `burst10m = 1`, and `Ban` and `GOAT` have `burst10m = 2`. Across all 201 rows, verified Spearman rank correlations show strong co-movement between `total_pools` and `zero_liq_pools` (`+0.833`) and between `zero_liq_pools` and `ladder_spread` (`+0.600`), negative correlation between `main_vol_share` and `side_vol_max` (`-0.630`) and between `total_pools` and `main_vol_share` (`-0.373`), a negative rank correlation between `burst10m` and `zero_liq_pools` (`-0.242`, reflecting twin templates with `burst10m = 2, zero_liq_pools = 1` versus multi-pool mature tokens with `burst10m = 1` and high `zero_liq_pools`), and essentially zero correlation between `mcap` and `total_pools` (`-0.022`). A companion normalized 24-hour birth-window file (`pumpfun_birth_shapes_normalized.json`, `n = 138`, 138/138 mint overlap, SHA-256 `7f74931592457497f2063c3b0c3bb8dd86ef9d8cb52b55d2feb9ea59effcd35a`) shows `zl_pools_24h >= 1` for 51 of 138 tokens (36.96%) and `birth_pools_1h >= 5` for 21 of 138 tokens, confirming that cumulative lifetime zero-liquidity prevalence (99.00%) overstates launch-window zero-liquidity incidence. Against the companion five-indicator open-source detector in snapshot profile (where fee-tier, JIT, and fixed side-payment indicators I2, I4, and I5 are explicitly marked `UNAVAILABLE`), **194 of 201 tokens score `CLEAR`** (including `PUMP`, `WSOS`, `WADDLESLIV`, `arc`, all 59 strict twin-template rows, and all 11 `mcap >= 50M` majors), **7 of 201 score `WARN`** (`e/acc`, `Verse`, `COLLECT`, `nub`, `baton`, `MICHI`, `RKC`), and **0 score `ALERT` or `CRITICAL`**.

**Explicit cross-chain overclaim guards.** Any citation of Section 6.10 or `pumpfun_shape_scores.json` is bound by seven negative constraints:
1. Do not state that "99% of pump.fun tokens are rigs."
2. Do not state that zero-liquidity pools alone prove manipulation or fee extraction.
3. Do not treat established high-pool tokens such as `PUMP`, `Fartcoin`, or `TROLL` as launch-moment XGAS analogs; high pool counts reflect multi-venue market maturity.
4. Do not conflate `burst10m = 2` (the modal twin-pool template, 59/201 strict) with a 10-pool or 59-pool launch burst.
5. Do not equate `ladder_spread = 1` with XGAS.DEV's roughly 17-fold empty-pool quoted ladder.
6. Do not interpret `main_vol_share >= 0.99` (34/201 tokens, median `side_vol_max = 0.5`) as hidden side-pool damage when secondary pools carry negligible volume.
7. Do not treat the author's separate Solana theatrical demonstration (`DEMO.md`) as a member of this 201-token file or as third-party evidence.

---

## 7. Discussion

**What the evidence shows.** Within identical bonding-curve mathematics, charts touched by frozen rigs graduate 3.4 to 6.4 percentage points more often than matched unblessed charts in the same observed curve state just before the touch, including in an untouched earlier window that did not exist when the 259-rig list was built. Two identification facts prevent calling this a clean natural experiment: blessed charts were already ahead over the prior 60 seconds in two of three lead checks, and same-UTC-day matched pairs show no reliable effect. The actors are addresses.

**What the evidence does not show.** The archive does not identify a person, a firm, a motive, or common control across addresses. It does not show that rig bonding-curve trades captured the ETH spent by other traders: rig curve flow across the 153 graduated launches is -0.20 ETH, graduated pools hold 372.70 ETH of principal at the cutoff, and curve fees (26.43 ETH) plus creator tax (42.98 ETH) account for 69.41 ETH. Retail loss is not identified by this archive.

**Why the identical-math design still matters.** Most empirical studies of token manipulation compare tokens that vary simultaneously in supply rules, fees, liquidity lockups, and pool architecture. Reading all four Pons curve immutables directly by `eth_call` eliminates curve heterogeneity across 12,871 main-window and 36,023 holdout launches. The remaining variation lies strictly in trading and liquidity provision. That is a stronger baseline comparison than a heterogeneous cross-token regression, though it is not a randomized trial.

**Alternative explanations, ranked by explanatory scope.**
1. *Selection on unobserved attention or momentum.* Rigs may arrive on charts already poised to run because of off-chain social channels, call groups, or short-horizon order-flow acceleration. The positive 60-second lead checks on the main window (+0.029) and re-derived holdout (+0.079) support this channel directly: matching on the level of `curve_progress` at `g` holds position fixed, not velocity.
2. *Selection on observed pre-blessing state only.* This corresponds to the baseline Table 1 read and represents the upper bound of what risk-set matching alone can support.
3. *Side-pool liquidity as active treatment.* Rig adds may change aggregator quotes, chart visibility, or attention coordination. Direct same-transaction atomic arbitrage between curve buys and rig side-pool sells in the native zero-hook subset accounts for only 29 transactions and 0.009 ETH of curve input, with zero graduations inside those transactions; whatever mechanism operates acts across charts and across days, not through same-block wash graduation.

**Operators and names.** A blockchain log records addresses, never persons or motives. A single principal rotating 259 keys, 259 independent copybots running similar templates, or an intermediate number of unrelated fleets generate the exact same behavioral treatment indicator. Unlinked addresses can also undercount a group. Questions requiring attribution to a natural person, beneficial owner, firm, or jurisdiction lie outside this paper and require Tier A identity evidence absent from public chain logs [19].

**Table 6. Attribution boundary for this paper.**

| Entity | Chain | Role in this paper | Explicitly not claimed |
|---|---|---|---|
| Pons V2 | 4663 | Launchpad fixing the four identical curve immutables and Meme Hook `0xE5e702641Ea86F4ae6cC3cDaeD2B886f976Be044` | Operator of third-party rigs; rig receipt of Pons hook fees |
| Robinhood Chain | 4663 | Settlement layer and public JSON-RPC log source | Identity of any EOA; party to external litigation |
| OKX `DexRouter` `0x6e2a35a7ad683cf634d91492d73bb7ff774c6919` | 4663 | Public router contract called by multiple wallets | Common control; private cross-chain helper (retracted 2026-10-03) |
| 259 frozen rigs | 4663 | Behavioral cohort: `>= 5` first-half launches with 24h side-pool add | A natural person, firm, cartel, or common-ownership network |
| Author `0x26E8134eCC3af5cCE32f34B03E7BD2f318B25158` | 4663 & Solana | Six associated main-window launches; disclosed tooling; none of 49 v1 addresses is a rig | Author is a third-party XGAS resident or studied rig |
| `pumpfun_shape_scores.json` | Solana | Descriptive cross-chain calibration (Section 6.10) | Causal test in Table 1 |

**Garden of forking paths.** The definition of blessing changed once, from early curve buyers to side-pool rig liquidity, at the author's direction (Amendment 4). The matching estimator changed once, from fixed checkpoints to risk-set matching, following adversarial review (Amendment 5). Each amendment was recorded in `DEFINITIONS.md` before its test ran (Appendix L), the holdout replication ran once with frozen code, and v2 freezes all subsequent robustness extensions in `preregistration.md` prior to execution.

---

## 8. Limitations

Results derive from one launchpad (Pons V2) on one chain (Robinhood Chain 4663) across two 14-day windows (main window plus an earlier 14-day holdout that emitted 3.11 times as many factory launches per day). The main-window risk-set estimate rests on 249 treated launches and 30 treated graduations, and its 14 October 0.5 SD calipered check (+4.6 points, 216 pairs, `[-0.5, 10.0]`) includes zero. Curve progress as matched is net external curve ETH divided by 4.2 ETH. All v1 data come from a single RPC provider; v2 requires a dual-endpoint equality check at pin block 87,700,165 before archival freeze. ERC-20 transfers, graduated-pool hook fees, off-chain hedges, and external venues are missing, leaving retail loss not identified by this archive. The 60-second lead test is reliably positive in two of three samples, and same-UTC-day matching is null across all three samples, forbidding unqualified causal claims. Common control across the 259 rigs is not established; the 3 October 2026 OKX public-router correction retracted an earlier common-control inference in the companion record. Off-chain attention (social feeds, messaging channels) remains unobserved. The author operated related liquidity and launch-cursor tooling during the main window; the five firewall tests in Section 6.7.1 must be executed on the final collector archive before this version is cited. No file in this paper identifies a natural person as a rig.

## 9. Conclusion

Holding bonding-curve mathematics identically fixed removes contract heterogeneity as an explanation for which launchpad tokens graduate. On Pons V2 (Robinhood Chain 4663), charts receiving a first side-pool liquidity add from an outcome-free behavioral cohort of 259 frozen addresses graduate 3.4 to 6.4 percentage points more often than matched unblessed charts in the same pre-touch state, replicating across an earlier holdout window under both the frozen address list and re-derived addresses. At the same time, positive 60-second pre-add progress leads in two of three samples and a null result under same-day matching bound the finding as a pre-treatment matched association rather than an unconfounded causal estimate. On the 153 graduated charts, ETH remains concentrated in graduated-pool reserves (372.70 ETH) and curve charges (69.41 ETH) rather than rig curve profit (-0.20 ETH), while missing transfers, hook fees, and hedges leave retail loss not identified by this archive. Finally, descriptive calibration of 201 Solana pump.fun tokens separates a ubiquitous twin-pool dust template from a small multi-pool subset, preventing unwarranted cross-chain extrapolation. The actors remain addresses, the attribution boundary remains closed, and every pending robustness extension is frozen in runnable preregistered code.

---

## 10. Data and Code Availability

- **Zenodo record:** DOI `10.5281/zenodo.24758966` (Version 2.0.0)
- **Repository:** `staccDOTsol/the-book`, branch `kingmaker-test` (commits `5311e50` and `9838e55`), directory `forensics/kingmaker` [5, 6], and revision archive `forensics/kingmaker/revision-2026-10-14` [24].
- **Frozen rig list and hashes:** `forensics/kingmaker/frozen/2026-10-13.json` (recompute SHA-256 of the frozen JSON and every source file digest listed inside it before relying on any table; `[PENDING_RPC_RUN]` in this offline v2 manuscript build because branch `kingmaker-test` is not checked out in the local `main` clone).
- **Preregistration and runnable v2 scripts:** `preregistration.md`, `LOCKED_NUMBERS.md`, `CHANGELOG_v1_to_v2.md`, and `scripts/` (`schema.sql`, `rig_fee_histogram.sql`, `match_riskset.sql`, `join_cluster_rigs.py`, `daily_launches.py`, `inference.py`, `placebo.py`, `classify_adds.py`, `simulate_retail_routes.py`, `drop_one_rig.py`, `author_firewall.py`, `matching_alternatives.py`).
- **Companion Solana calibration input:** `forensics/pumpfun_shape_scores.json` (SHA-256 `776f0a0814913e3c19f077a55101e5773b7034c8463a9ee37dd1a96269a68cf0`), calibrated via `calibrate_pumpfun.py` and verified via the companion manifest `verify.py`.
- **Raw archives:** Full event-level logs (3.2 GB for holdout curve trades) are excluded from git and regenerable from public Robinhood Chain 4663 JSON-RPC (`https://rpc.mainnet.chain.robinhood.com`) using the published collectors.

---

## 11. Author Involvement, Funding, and Competing Interests

Jarett Dunn, also known as `staccoverflow`, discloses his involvement in the May 2024 pump.fun exploit and the EXPOSE demonstration described in earlier work. These connections are disclosed as relevant nonfinancial interests.

The author has launched tokens on Pons and has built and operated liquidity and launch tooling on Robinhood Chain and Solana, documented in the author's separate operations archive. Six main-window launches are associated with the author: five created by an author address and one whose token appears in the author's records. None of the 49 author-associated addresses screened in v1 is on the frozen rig list or the early-buyer list.

From 3 October 2026, inside the main window, the author operated a hookless launch-cursor keeper (`the-book-q-keeper`) on Robinhood Chain that queued Pons launches and, when executed, would open `X/Q` side pools. That operational system is separated from the public cold evidentiary record and is never cited as third-party evidence. Its published contract and signer addresses are pinned in the Section 6.7.1 firewall set `F`. Whether its Hookless LP executor (`0x42287032A1994A77CAf22C2A3e7eAa98fd05A315`) added side-pool liquidity on five or more launches in either study window is a closed empirical question rather than a disclosure gap, answered directly from chain logs by Section 6.7.1 Test 5 (`scripts/author_firewall.py`). The author received no funding for this work.

---

## 12. AI Use Disclosure

Data collection code, initial statistical analysis, and v1 manuscript text were produced with Claude Opus 5.5 (Anthropic) in Claude Code at the author's direction. Version 2.0.0 statistical reconciliation, attribution-boundary hardening, preregistered robustness scripts, and cross-chain calibration auditing were drafted with agentic AI assistance at the author's direction. The author is responsible for all content.

---

## Appendix L: Amendment History and the Early-Buyer Analysis

The definitions file (`DEFINITIONS.md`) was written before any outcome was computed and amended five times, each recorded prior to running the affected test [5]:
- **Amendment 1:** Added a "contested" universe requiring at least three retail buyers, because most factory launches receive no external buying.
- **Amendments 2 and 3:** Defined blessing initially as early bonding-curve buying by a recurring wallet list and added a planned pump.fun test, whose King of the Hill outcome could not be measured because pump.fun no longer exposes it.
- **Amendment 4:** Redefined blessing as side-pool rig liquidity at the author's direction.
- **Amendment 5:** Replaced fixed-checkpoint matching with balanced risk-set matching after adversarial review identified post-treatment conditioning.

Under the superseded early-buyer definition, 1,357 wallets that bought early in at least three first-half launches (at least two of which graduated) were present early in 142 of 145 contested held-out launches that graduated. Matched on early retail demand, launches they bought graduated roughly twice as often as launches they did not. As a group they ended close to flat on the curve, and 556 of them transferred tokens directly to one another. By contrast, wallets that merely bought early across many launches without outcome selection performed worse than matched launches without them. These earlier results are reported for completeness; the outcome-free rig-liquidity test in the main text is the primary test.

---

## Appendix M: Superseded Checkpoint Design Results

**Table 5. Superseded fixed-checkpoint matching design.** Identical-math launches with at least three retail buyers, blessed by the checkpoint versus unblessed, matched on curve progress, retail buyers, and creator buy at the checkpoint (measured post-treatment for blessed charts).

| Window | Checkpoint | Raw (blessed vs unblessed) | Matched rate (blessed vs control) | One-sided p |
|---|---|---|---|---:|
| Main, held-out half | 10 min | 16/157 vs 16/2,789 | 10.2% vs 1.9% | 0.004 |
| Main, held-out half | 1 h | 12/222 vs 7/2,805 | 5.4% vs 6.3% | 0.76 |
| Main, held-out half | 6 h | 8/238 vs 0/2,808 | 3.4% vs 0.0% | 0.005 |
| Holdout, frozen list | 10 min | 90/993 vs 119/12,349 | 9.1% vs 8.6% | 0.35 |
| Holdout, frozen list | 1 h | 62/1,205 vs 24/12,308 | 5.1% vs 3.3% | 0.009 |
| Holdout, frozen list | 6 h | 26/1,216 vs 9/12,373 | 2.1% vs 4.3% | 1.00 |
| Holdout, rule re-applied | 10 min | 72/739 vs 48/6,687 | 9.7% vs 7.0% | 0.024 |
| Holdout, rule re-applied | 1 h | 43/885 vs 10/6,655 | 4.9% vs 4.0% | 0.19 |
| Holdout, rule re-applied | 6 h | 22/896 vs 4/6,682 | 2.5% vs 3.1% | 0.85 |

---

## Appendix N: Technical Measurement Specifications, RPC Calls, and Inference Design

### N.1 Verified RPC Calls and Event Topic Hashes (Robinhood Chain 4663)

| Purpose | JSON-RPC method | Contract / topic0 pin | Actor attribution rule |
|---|---|---|---|
| Confirm chain | `eth_chainId` | Must equal `0x1237` (4663) | n/a |
| Enumerate factory launches | `eth_getLogs` | Factory `0x7eD598BcEf8bd9Edd8C97A195C6d13f40801EC7e`, `TokenLaunched` `0x8d4aad4953d0ca700d468f3753aa14432d1b35b43ec6409f051fb6aa43a89607` | Event `deployer` (not trader) |
| Read identical curve math | `eth_call` | `phantomQuote()`, `feeBps()`, `creatorTaxBps()`, `graduationThreshold()` on each curve | n/a (never trust event word 2) |
| Decode bonding-curve trades | `eth_getLogs` | `CurveBuy`, `CurveSell`, `CurveCompleted` | Event `recipient` (never `tx.from`) |
| Enumerate v4 side pools and adds | `eth_getLogs` | PoolManager `0x8366a39CC670B4001A1121B8F6A443A643e40951`; `Initialize` `0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438`; `ModifyLiquidity` `0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec` | `eth_getTransactionByHash().from` |
| Attribute graduated-pool swaps | `eth_getLogs` + `eth_getTransactionByHash` | PoolManager `Swap` `0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f` through block `87,700,165` | `tx.from` (never pool sender) |
| Identify Pons registrations | `eth_getLogs` | Pons V2 Meme Hook `0xE5e702641Ea86F4ae6cC3cDaeD2B886f976Be044`; `PoolRegistered` `0x01bf263a1db1652580721573296e1a1fa70b3d4c87f61d02a69c4e1109d2d573` | Launchpad graduation marker |

### N.2 Inference Design Summary (v1 vs v2)

| Choice | v1 preprint | v2 upgrade | Rationale |
|---|---|---|---|
| Cluster unit | Treated launch's creator | Creator plus explicit Table C cluster counts | Prevents 30 graduations hiding inside < 15 creators |
| Bootstrap resamples | 10,000 | 10,000, frozen seed `20261013` | Bit-reproducible intervals |
| Tail test | One-sided (share `<= 0`) | One-sided plus two-sided in `scripts/inference.py` | Transparent reporting |
| Alternative clustering | Superseded design only | Two-way `(creator, utc_day)` and `(creator, rig)` plus wild Rademacher & sign-flip | Tests creator, day, and rig dependence |
| Multiplicity control | Superseded checkpoints only | Holm-Bonferroni across the three Table 1 tests | Controls family-wise error rate |
| Unobserved confounding | Qualitative discussion only | Rosenbaum bounds (`Gamma` 1.0 to 1.5) | Quantifies sensitivity to the 60-second lead |

---

## Notes and References

1. Pons, V2 documentation: contracts, bonding curve, Uniswap v4 pools and hook fees, accessed 2026-10-13. `https://docs.ponsfamily.com/v2`
2. Pons V2 `PonsV2BondingCurve` contract: `CurveBuy`, `CurveSell`, `CurveCompleted` events and `phantomQuote`, `feeBps`, `creatorTaxBps`, `graduationThreshold` immutables, deployed by factory `0x7eD598BcEf8bd9Edd8C97A195C6d13f40801EC7e` on chain 4663.
3. Uniswap, `v4-core`: the `PoolManager` contract and its `Initialize`, `ModifyLiquidity`, and `Swap` events. `https://github.com/Uniswap/v4-core`
4. Uniswap v4 `PositionManager` on chain 4663, `0x58daec3116aae6D93017bAAea7749052E8a04fA7` ("Uniswap v4 Positions NFT"; `poolManager()` returns `0x8366a39CC670B4001A1121B8F6A443A643e40951`).
5. `staccDOTsol/the-book`, `forensics/kingmaker/DEFINITIONS.md` (definitions and Amendments 1 to 5) and analysis code, branch `kingmaker-test`, commits `5311e50` and `9838e55`. `https://github.com/staccDOTsol/the-book/tree/kingmaker-test/forensics/kingmaker`
6. `staccDOTsol/the-book`, `forensics/kingmaker/frozen/2026-10-13.json`: frozen rig and early-buyer lists, rules, and SHA-256 hashes of main-window source files.
7. Robinhood Chain (chain 4663) public JSON-RPC, logs with block timestamps, collected 2026-10-13.
8. Xu and Livshits (2019), *The Anatomy of a Cryptocurrency Pump-and-Dump Scheme*, 28th USENIX Security Symposium.
9. Cernera, La Morgia, Mei, and Sassi (2023), *Token Spammers, Rug Pulls, and Sniper Bots: An Analysis of the Ecosystem of Tokens in Ethereum and in the Binance Smart Chain (BNB)*, 32nd USENIX Security Symposium.
10. Naviglio, Tarantelli, and Lillo (2026), *Price manipulation schemes of new cryptotokens in decentralized exchanges*, EPJ Data Science 15, article 10. `https://doi.org/10.1140/epjds/s13688-025-00602-5`
11. Victor and Weintraud (2021), *Detecting and Quantifying Wash Trading on Decentralized Cryptocurrency Exchanges*, Proceedings of The Web Conference. `https://doi.org/10.1145/3442381.3449824`
12. Lehar, Parlour, and Zoican (2024), *Fragmentation and optimal liquidity supply on decentralized exchanges*, arXiv working paper. `https://arxiv.org/abs/2307.13772v7`
13. Zhu et al. (2026), *What Drives Liquidity on Decentralized Exchanges? Evidence from the Uniswap Protocol*, FC 2025 International Workshops, LNCS 15753, pp. 78 to 93. `https://doi.org/10.1007/978-3-032-00492-5_6`
14. Adams, Chan, Markovich, and Wan (2025), *Don't Let MEV Slip: The Costs of Swapping on the Uniswap Protocol*, FC 2024, LNCS 14744, pp. 172 to 191. `https://doi.org/10.1007/978-3-031-78676-1_10`
15. Li, Propert, and Rosenbaum (2001), *Balanced risk set matching*, Journal of the American Statistical Association 96(455), pp. 870 to 882.
16. Holm (1979), *A simple sequentially rejective multiple test procedure*, Scandinavian Journal of Statistics 6(2), pp. 65 to 70.
17. Cameron, Gelbach, and Miller (2008), *Bootstrap-based improvements for inference with clustered errors*, Review of Economics and Statistics 90(3), pp. 414 to 427.
18. Dunn (2026), *Price: A Function of Liquidity*, manuscript submitted to Ledger, October 2026.
19. `staccDOTsol/the-book`, `forensics/record/40-onchain-xgasdev.md` and `50-cluster.md` (plus v2 `45-attribution-boundary.md` and `55-evidence-tier-rubric.md`): high-fee side pools and the 2026-10-03 OKX public-router correction.
20. Barbon and Ranaldo (2026), *On the Quality of Cryptocurrency Markets: Centralized vs. Decentralized Exchanges*, Management Science. `https://doi.org/10.1287/mnsc.2024.07703`
21. Kirste et al. (2024), *On the influence of conventional and automated market makers on market quality in cryptoeconomic systems*, Electronic Markets 34, article 42. `https://doi.org/10.1007/s12525-024-00723-1`
22. Sadeghi et al. (2026), *Not All LPs Are Equal: The Active-Passive Gap in Automated Market Maker Liquidity Provision*, arXiv working paper. `https://arxiv.org/abs/2609.37963`
23. Cong, Li, Tang, and Yang (2021 draft), *Crypto Wash Trading*, Cowles Foundation working paper. `https://cowles.yale.edu/sites/default/files/2022-11/cryptowashtrading040521-crypto-wash-trading.pdf`
24. `staccDOTsol/the-book`, `forensics/kingmaker/revision-2026-10-14`: design recorded 14 October 2026 (`DESIGN.md`, `DRAIN_DESIGN.md`, `MECHANISM_PLAN.md`) and outputs.
