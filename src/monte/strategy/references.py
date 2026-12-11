"""Causal, equal-venue references built entirely from native signals."""
from dataclasses import dataclass
from typing import Mapping, Sequence
from monte.signals import Constant, Cond, EMA, Expression, Hold, Invalid, MarketDataTimestamp, Midpoint, Now, PreviousPacket, Signal, TimeClock


@dataclass(frozen=True)
class ReferenceSignals:
    fair_value: Signal
    diagnostics: Mapping[str, Signal]


def basis_adjusted_reference(traded: str, venues: Mapping[str, Sequence[str]], *,
    basis_seconds: float = 60, max_age_seconds: float = 2, outlier_bps: float = 50,
    min_venues: int = 3, max_shift_bps: float = 20,
    asset_aliases: Mapping[str, str] | None = None) -> ReferenceSignals:
    """Normalize USD-family references by prior causal basis; not an FX conversion.

    Average categories within each venue, then use an exact eligible-venue
    median. Missing/invalid native feeds conservatively retain native strategy
    invalid-feed handling; age/outlier failures exclude otherwise valid points.
    """
    if min(basis_seconds, max_age_seconds, outlier_bps, max_shift_bps) <= 0 or min_venues < 1:
        raise ValueError("reference safeguards must be positive")
    if len(venues) < min_venues or any(not v for v in venues.values()):
        raise ValueError("not enough nonempty reference venues")
    def base(instrument):
        symbol=instrument.split('.',1)[-1]
        for suffix in ('USDTP','USDCP','USDP','USDT','USDC','USD'):
            if symbol.endswith(suffix):return (asset_aliases or {}).get(instrument,symbol[:-len(suffix)])
        raise ValueError('only USD/USDT/USDC reference quotes are supported')
    traded_base=base(traded)
    for venue, instruments in venues.items():
        if any(not i.startswith(venue + '.') or base(i)!=traded_base for i in instruments):
            raise ValueError("reference IDs must match venue and use USD-family quotes")
    anchor = Midpoint(traded)
    clock = TimeClock(1)
    # Refresh expiry at 10Hz, conservatively subtracting two clock intervals (including paper timer fairness).
    # Raw Now would invalidate every venue rank graph on every unrelated packet.
    freshness_interval = min(0.1, max_age_seconds / 4)
    freshness_now = Hold(Now(), TimeClock(freshness_interval))
    values, eligible, feed_flags = [], [], []
    for _, instruments in sorted(venues.items()):
        weighted, flags = [], []
        for instrument in sorted(set(instruments)):
            mid = Midpoint(instrument)
            ratio = Expression('s0/s1', [mid, anchor])
            basis = PreviousPacket(EMA(ratio, clock, Constant(2 * basis_seconds - 1)))
            adjusted = Expression('s0/s1', [mid, basis])
            last_packet = MarketDataTimestamp(instrument)
            has_packets = Expression('s0>0', [last_packet])
            fresh = Expression(f's0*((s1-s2)<={(max_age_seconds-2*freshness_interval)*1e9})', [has_packets, freshness_now, last_packet])
            outlier_ok = Expression(f'abs(s0/s1-1)*10000<={outlier_bps}', [adjusted, anchor])
            flag = Cond(fresh, outlier_ok, Constant(0))
            flags.append(flag); feed_flags.append(flag)
            weighted.append(Cond(flag, adjusted, Constant(0)))
        count = Expression('+'.join(f's{i}' for i in range(len(flags))), flags)
        total = Expression('+'.join(f's{i}' for i in range(len(weighted))), weighted)
        values.append(Expression('s0/max(1,s1)', [total, count]))
        eligible.append(Expression('s0>0', [count]))
    n = len(values)
    count = Expression('+'.join(f's{i}' for i in range(n)), eligible)
    # Deterministic rank with venue-index tie breaks. The middle one/two
    # ranks satisfy n-2 <= 2*rank <= n for odd/even eligible counts.
    selected = []
    for i in range(n):
        terms = [f'if(s{n+j}>0,if(s{j}<s{i},1,if(s{j}==s{i},{int(j<i)},0)),0)' for j in range(n) if j != i]
        rank = Expression('+'.join(terms) or '0', values + eligible)
        selected.append(Expression('s0*(2*s1>=s2-2)*(2*s1<=s2)', [eligible[i], rank, count]))
    weights = Expression('+'.join(f's{i}' for i in range(n)), selected)
    center_sum = Expression('+'.join(f's{i}*s{n+i}' for i in range(n)), values + selected)
    median = Expression('s0/max(1,s1)', [center_sum, weights])
    valid = Expression(f's0>={min_venues}', [count])
    safe = Cond(valid, median, Invalid())
    fair = Expression(f'clamp(s0,s1*(1-{max_shift_bps}/10000),s1*(1+{max_shift_bps}/10000))', [safe, anchor])
    total = Expression('+'.join(f's{i}*s{n+i}' for i in range(n)), values + eligible)
    masked_min = [Cond(g, v, Expression('s0*1e9', [anchor])) for g,v in zip(eligible,values)]
    masked_max = [Cond(g, v, Constant(0)) for g,v in zip(eligible,values)]
    diagnostics = {
        'minimum': Cond(valid,Expression('min('+','.join(f's{i}' for i in range(n))+')',masked_min),Invalid()),
        'maximum': Cond(valid,Expression('max('+','.join(f's{i}' for i in range(n))+')',masked_max),Invalid()),
        'mean': Cond(valid,Expression('s0/max(1,s1)',[total,count]),Invalid()),
        'median': safe,
        'eligible_venues': count,
        'eligible_feeds': Expression('+'.join(f's{i}' for i in range(len(feed_flags))),feed_flags),
    }
    return ReferenceSignals(fair, diagnostics)


def compile_references(roots: Mapping[str, Signal]) -> tuple[list[dict], dict[str, str]]:
    """Compile a shared native DAG once, retaining the framework's exact IDs.

    Signal.id/closure recursively revisit shared children. A multi-venue
    rank graph needs an identity-local memo; this does not change global
    Signal caching/mutation behavior or the native JSON contract.
    """
    from monte._hashing import canonical_json_digest
    memo, configs = {}, {}

    def value(item):
        if isinstance(item, Signal):
            key = id(item)
            if key not in memo:
                params = value(item.params)
                signal_id = f'{item.name}:{canonical_json_digest(params, 16)}'
                memo[key] = signal_id
                configs.setdefault(signal_id, {'id': signal_id, 'type': item.name, **params})
            return memo[key]
        if isinstance(item, Mapping):
            return {k: value(v) for k,v in item.items()}
        if isinstance(item, (list, tuple)):
            return [value(v) for v in item]
        return item

    ids = {key: value(signal) for key,signal in roots.items()}
    return list(configs.values()), ids
