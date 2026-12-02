"""Statistics for the benchmark matrix (benchmark/matrix.py): pure functions, no I/O.

Verdicts work on the log ratio d = ln(SQ) - ln(RMQ). For a lower-is-better metric (latency,
RSS) the "advantage" is -d, so every rule below reads "advantage above the target is a win".

CONFIRM and CERTIFY pair adjacent segments of one block (n = 2 pairs per block) and look only
after 2, 4 and 8 blocks. Each look uses a t interval at the per-look level; the 98.33% level
keeps three looks at or below 5% wrong WIN or LOSS per cell (Bonferroni). SCREEN has one block,
so it borrows its noise from every cell of the same class in the run (and from noise.json).
"""

import math
import random

LOOKS = (2, 4, 8)  # blocks
# Two-sided t quantiles for df = 2 * blocks - 1 at each look.
T_TABLE = {
    "98.33": {3: 4.857, 7: 3.128, 15: 2.694},
    "95": {3: 3.182, 7: 2.365, 15: 2.131},
}
SCREEN_Z = 2.0
WIN_MARGIN, LOSS_MARGIN = 1.05, 0.95
P99_MAX_BLOCKS = 4
DEFAULT_NOISE_VAR = 0.05 ** 2  # per-segment variance of ln(metric) when nothing is known
BOOTSTRAP_ROUNDS = 2000

DECIDED = ("WIN", "LOSS", "TIE", "BELOW-TARGET")


def advantage(d, higher_is_better):
    return d if higher_is_better else -d


def classify(lo, hi, target=None, final=False):
    """Verdict for an advantage interval [lo, hi] in log space.

    WIN: the whole interval is above ln(target) (target defaults to the 1.05 margin).
    LOSS: the whole interval is below ln(0.95).
    With a target: BELOW-TARGET when the whole interval is below ln(target) and it is not a LOSS
    (the question "is this a wide win" is answered: no). Without one: TIE when the whole interval
    is inside [ln(0.95), ln(1.05)]. Otherwise undecided: None, or UNRESOLVED at the final look.
    """
    win_at = math.log(target if target else WIN_MARGIN)
    loss_at = math.log(LOSS_MARGIN)
    if lo > win_at:
        return "WIN"
    if hi < loss_at:
        return "LOSS"
    if target and hi < win_at:
        return "BELOW-TARGET"
    if not target and lo >= loss_at and hi <= math.log(WIN_MARGIN):
        return "TIE"
    return "UNRESOLVED" if final else None


def mean_sd(values):
    n = len(values)
    m = sum(values) / n
    if n < 2:
        return m, 0.0
    return m, math.sqrt(sum((v - m) ** 2 for v in values) / (n - 1))


def pair_diffs(pairs):
    """pairs: [(sq, rmq)] of positive numbers -> [ln(sq) - ln(rmq)]."""
    return [math.log(a) - math.log(b) for a, b in pairs]


def t_quantile(n_pairs, level):
    table = T_TABLE[level]
    df = n_pairs - 1
    if df not in table:
        raise ValueError(f"no t quantile for df={df} at {level}%: looks are at {LOOKS} blocks only")
    return table[df]


def paired_interval(pairs, level):
    """(d, lo, hi) of the mean log ratio over adjacent pairs, t interval at `level`."""
    diffs = pair_diffs(pairs)
    d, s = mean_sd(diffs)
    h = t_quantile(len(diffs), level) * s / math.sqrt(len(diffs))
    return d, d - h, d + h


def paired_verdict(pairs, higher_is_better, level, target=None, final=False):
    d, lo, hi = paired_interval(pairs, level)
    a_lo, a_hi = sorted((advantage(lo, higher_is_better), advantage(hi, higher_is_better)))
    return {"ratio": math.exp(d), "ci": (math.exp(lo), math.exp(hi)), "n": len(pairs),
            "verdict": classify(a_lo, a_hi, target, final)}


# ---------------------------------------------------------------- SCREEN

def replicate_variance(replicates):
    """replicates: [(x1, x2)] two segments of one broker in one cell, over the cells of a class.
    Pooled per-segment variance of ln(x): sum(r^2) / (2m) with r = ln(x1) - ln(x2)."""
    rs = [math.log(a) - math.log(b) for a, b in replicates]
    if not rs:
        return None
    return sum(r * r for r in rs) / (2 * len(rs))


def screen_noise(replicates_sq, replicates_rmq, stored=None):
    """Per-broker variance: the larger of this run's pooled replicate variance and the stored
    value from the last CERTIFY (noise.json), DEFAULT_NOISE_VAR when neither exists."""
    stored = stored or {}
    out = {}
    for broker, reps in (("sq", replicates_sq), ("rmq", replicates_rmq)):
        v = [x for x in (replicate_variance(reps), stored.get(broker)) if x is not None]
        out[broker] = max(v) if v else DEFAULT_NOISE_VAR
    return out


def screen_verdict(sq_values, rmq_values, noise, higher_is_better, target=None):
    """d = mean ln(SQ) - mean ln(RMQ); CI = d +/- 2.0 * sqrt(var_sq / n_sq + var_rmq / n_rmq).
    SCREEN never certifies: an undecided cell is UNCLEAR, and TIE is not called."""
    d = (sum(map(math.log, sq_values)) / len(sq_values)) - (sum(map(math.log, rmq_values)) / len(rmq_values))
    h = SCREEN_Z * math.sqrt(noise["sq"] / len(sq_values) + noise["rmq"] / len(rmq_values))
    lo, hi = d - h, d + h
    a_lo, a_hi = sorted((advantage(lo, higher_is_better), advantage(hi, higher_is_better)))
    v = classify(a_lo, a_hi, target)
    if v in (None, "TIE"):
        v = "UNCLEAR"
    return {"ratio": math.exp(d), "ci": (math.exp(lo), math.exp(hi)), "n": min(len(sq_values), len(rmq_values)),
            "verdict": v}


# ---------------------------------------------------------------- latency histograms

def merge_hist(hists):
    """hists: iterables of [upper_us, count] -> sorted [[upper_us, count]] with summed counts."""
    acc = {}
    for h in hists:
        for upper, count in h:
            acc[upper] = acc.get(upper, 0) + count
    return sorted([u, c] for u, c in acc.items() if c > 0)


def percentile(hist, pct):
    """Nearest-rank percentile of a merged histogram, in the histogram's unit (None if empty)."""
    total = sum(c for _, c in hist)
    if total == 0:
        return None
    rank = max(1, math.ceil(pct / 100 * total))
    seen = 0
    for upper, count in hist:
        seen += count
        if seen >= rank:
            return upper
    return hist[-1][0]


def pooled_percentile_verdict(sq_hists, rmq_hists, pct, level, target=None, final=False, seed=1):
    """Ratio of pooled percentiles; interval from a percentile bootstrap over segments: each
    broker's segments are resampled with replacement. Lower is better."""
    point_sq = percentile(merge_hist(sq_hists), pct)
    point_rmq = percentile(merge_hist(rmq_hists), pct)
    if not point_sq or not point_rmq:
        return None
    rng = random.Random(seed)
    logs = []
    for _ in range(BOOTSTRAP_ROUNDS):
        a = percentile(merge_hist(rng.choice(sq_hists) for _ in sq_hists), pct)
        b = percentile(merge_hist(rng.choice(rmq_hists) for _ in rmq_hists), pct)
        if a and b:
            logs.append(math.log(a) - math.log(b))
    logs.sort()
    alpha = 1 - float(level) / 100
    lo = logs[int(math.floor(alpha / 2 * (len(logs) - 1)))]
    hi = logs[int(math.ceil((1 - alpha / 2) * (len(logs) - 1)))]
    d = math.log(point_sq) - math.log(point_rmq)
    return {"ratio": math.exp(d), "ci": (math.exp(lo), math.exp(hi)), "n": min(len(sq_hists), len(rmq_hists)),
            "verdict": classify(-hi, -lo, target, final)}


# ---------------------------------------------------------------- run checks

def lag_growth(lag_start, lag_end, confirmed_in_window):
    """Backlog built during the window as a share of what was confirmed in it."""
    if not confirmed_in_window:
        return None
    return (lag_end - lag_start) / confirmed_in_window


def warmup_gap(series, warmup_s, window_s):
    """First measured second against the mean of the rest of the window, as ratio - 1."""
    measured = series[warmup_s:warmup_s + window_s]
    if len(measured) < 2:
        return None
    rest = sum(measured[1:]) / (len(measured) - 1)
    return measured[0] / rest - 1 if rest else None


def keeps_up(confirmed_in_window, measured_ns, offered_rate, share=0.99):
    return measured_ns > 0 and confirmed_in_window / (measured_ns / 1e9) >= share * offered_rate


# ---------------------------------------------------------------- budget scheduler

def blocks_to_decide(pairs, higher_is_better, level, target=None):
    """Smallest look (in blocks) at which, if the mean and spread stay as observed, the interval
    decides; None when no look up to the last decides. Projection keeps d and s fixed."""
    diffs = pair_diffs(pairs)
    d, s = mean_sd(diffs)
    for blocks in LOOKS:
        n = 2 * blocks
        if n < len(diffs):
            continue
        h = T_TABLE[level][n - 1] * s / math.sqrt(n)
        a_lo, a_hi = sorted((advantage(d - h, higher_is_better), advantage(d + h, higher_is_better)))
        if classify(a_lo, a_hi, target) is not None:
            return blocks
    return None


def next_look(blocks_done):
    """The next look strictly after `blocks_done` blocks, None after the last."""
    return next((b for b in LOOKS if b > blocks_done), None)


def pick_next(cells):
    """cells: [{"name", "blocks", "need"}] for undecided cells, "need" from blocks_to_decide over
    the cell's undecided metrics (max over metrics, None = undecidable). Returns the name of the
    cell that needs the fewest additional blocks to decide, or None when nothing can advance.
    Undecidable cells come last, then by fewest blocks to their next look."""
    ranked = []
    for c in cells:
        look = next_look(c["blocks"])
        if look is None:
            continue
        need = c["need"]
        extra = (need - c["blocks"]) if need is not None and need > c["blocks"] else None
        ranked.append((extra is None, extra if extra is not None else 0, look - c["blocks"], c["name"]))
    return min(ranked)[3] if ranked else None
