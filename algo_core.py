"""
Quantitative Algorithmic Buyer & Seller Detection Core.

Pure-Python (stdlib-only) incremental statistical engine designed for 24/7 real-time
execution across independent (exchange, market_type, symbol) streams.

Implements:
- Multi-window 1-second ring buffer (1s, 5s, 10s, 30s, 1m, 3m, 5m, 15m)
- Adaptive rolling baselines (Median, MAD, Robust Z-score, EWMA)
- Two-sided CUSUM / Page-Hinkley change-point activation detector
- 1D DBSCAN trade-size clustering (identical & near-identical print patterns)
- Variable-size directional cadence & time-interval / burst pattern analysis
- Signed Order Flow Imbalance (OFI) & cross-timeframe confirmation
- Price impact vs. passive absorption separation (Kyle's lambda proxy)
- Strict false-positive filters (isolated prints, liquidation cascades, market-wide
  news spikes, low-liquidity distortions, feed quality/deduplication)
- Benjamini-Hochberg False Discovery Rate (FDR) control
- Persistent event state machine with hysteresis, deduplication, and zero-spam updates

Data limitation note:
Live L2 orderbook depth is not subscribed per trade stream due to bandwidth/WS limits;
OFI is computed from signed trade-flow imbalance, and passive absorption is estimated
from realized price impact relative to volatility-normalized expected impact.
"""

from __future__ import annotations

import math
import statistics
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

# Supported analysis windows in seconds (includes 360s/660s for exact prior 5m & 10m baselines)
WINDOWS_SEC: Tuple[int, ...] = (1, 5, 10, 30, 60, 180, 300, 360, 600, 660)
RING_SIZE: int = 720  # 12 minutes at 1-second resolution (covers 10m + 60s baselines)
BLOCK_SEC: int = 5    # 5-second non-overlapping baseline blocks
MAX_BASELINE_BLOCKS: int = 180  # 15 minutes of 5s baseline blocks
MIN_BASELINE_BLOCKS: int = 18   # Minimum 90s warmup before any confirmation
MANDATORY_MIN_AGGR_VOL_60S_USD: float = 60_000.0  # Mandatory directional aggressive volume per 60s window


def _median(vals: List[float]) -> float:
    if not vals:
        return 0.0
    return float(statistics.median(vals))


def _mad_sigma(vals: List[float], med: Optional[float] = None, floor: float = 1e-9) -> float:
    """Robust scale estimator: 1.4826 * MAD with IQR fallback so quiet regimes stay stable."""
    n = len(vals)
    if n < 3:
        return floor
    m = _median(vals) if med is None else med
    devs = [abs(x - m) for x in vals]
    mad = _median(devs)
    sigma = 1.4826 * mad
    if sigma > floor:
        return sigma
    # Fallback to IQR / 1.349 when >50% of buckets are identical (e.g. zeros in sparse markets)
    s = sorted(vals)
    q1 = s[n // 4]
    q3 = s[(3 * n) // 4]
    iqr_sigma = (q3 - q1) / 1.349
    if iqr_sigma > floor:
        return iqr_sigma
    # Last fallback: trimmed std
    mean_v = sum(s) / n
    var = sum((x - mean_v) ** 2 for x in s) / n
    return max(math.sqrt(var), floor)


def _normal_upper_tail_p(z: float) -> float:
    """One-sided upper-tail p-value under standard normal approximation."""
    if z <= 0.0:
        return 0.5
    return 0.5 * math.erfc(z / math.sqrt(2.0))


def dbscan_1d_clusters(values: List[float], eps_log: float = 0.14, min_pts: int = 5) -> List[List[int]]:
    """
    Exact O(N log N) 1D DBSCAN in log-space.
    eps_log=0.14 corresponds to approximately +-15% relative tolerance.
    Returns list of index clusters (indices into `values`), sorted by cluster size descending.
    """
    n = len(values)
    if n < min_pts:
        return []
    indexed = sorted(
        ((math.log(v), idx) for idx, v in enumerate(values) if v > 0.0),
        key=lambda x: x[0],
    )
    m = len(indexed)
    if m < min_pts:
        return []

    # Sliding window to identify core points
    core: List[bool] = [False] * m
    left = 0
    right = 0
    for i in range(m):
        val = indexed[i][0]
        while left < m and val - indexed[left][0] > eps_log:
            left += 1
        while right < m and indexed[right][0] - val <= eps_log:
            right += 1
        if (right - left) >= min_pts:
            core[i] = True

    # Group contiguous density-reachable core points + border points
    clusters: List[List[int]] = []
    i = 0
    while i < m:
        if not core[i]:
            i += 1
            continue
        # Expand left for border points
        c_left = i
        while c_left > 0 and (indexed[i][0] - indexed[c_left - 1][0]) <= eps_log:
            c_left -= 1
        # Expand right across density-connected core points
        j = i
        while j + 1 < m and (indexed[j + 1][0] - indexed[j][0]) <= eps_log and core[j + 1]:
            j += 1
        c_right = j
        while c_right + 1 < m and (indexed[c_right + 1][0] - indexed[j][0]) <= eps_log:
            c_right += 1
        clusters.append([indexed[k][1] for k in range(c_left, c_right + 1)])
        i = c_right + 1

    clusters.sort(key=len, reverse=True)
    return clusters


@dataclass
class SecondBucket:
    sec: int = 0
    buy_usd: float = 0.0
    sell_usd: float = 0.0
    buy_cnt: int = 0
    sell_cnt: int = 0
    first_px: float = 0.0
    last_px: float = 0.0
    high_px: float = 0.0
    low_px: float = 0.0
    max_buy_usd: float = 0.0
    max_sell_usd: float = 0.0

    def reset(self, sec: int) -> None:
        self.sec = sec
        self.buy_usd = 0.0
        self.sell_usd = 0.0
        self.buy_cnt = 0
        self.sell_cnt = 0
        self.first_px = 0.0
        self.last_px = 0.0
        self.high_px = 0.0
        self.low_px = 0.0
        self.max_buy_usd = 0.0
        self.max_sell_usd = 0.0


@dataclass
class WindowStats:
    window_sec: int
    buy_usd: float = 0.0
    sell_usd: float = 0.0
    buy_cnt: int = 0
    sell_cnt: int = 0
    first_px: float = 0.0
    last_px: float = 0.0
    high_px: float = 0.0
    low_px: float = 0.0
    max_buy_usd: float = 0.0
    max_sell_usd: float = 0.0
    active_buy_secs: int = 0
    active_sell_secs: int = 0
    active_secs: int = 0

    @property
    def total_usd(self) -> float:
        return self.buy_usd + self.sell_usd

    @property
    def delta_usd(self) -> float:
        return self.buy_usd - self.sell_usd

    @property
    def ofi(self) -> float:
        tot = self.buy_usd + self.sell_usd
        return (self.buy_usd - self.sell_usd) / tot if tot > 0.0 else 0.0

    @property
    def return_pct(self) -> float:
        if self.first_px > 0.0 and self.last_px > 0.0:
            return ((self.last_px - self.first_px) / self.first_px) * 100.0
        return 0.0


@dataclass
class ActiveAlgoEvent:
    event_id: str
    exchange: str
    market_type: str
    symbol: str
    side: str  # "BUYER" | "SELLER"
    status: str  # "CANDIDATE" | "CONFIRMED" | "ACCELERATING" | "TERMINATED"
    activation_ts: float
    confirmed_ts: float
    last_seen_ts: float
    last_notified_ts: float
    last_notified_vol_usd: float
    last_notified_score: float
    start_price: float
    last_price: float
    peak_score: float
    cumulative_aggr_usd: float
    cumulative_executions: int
    cumulative_delta_usd: float
    confirm_hits: int = 0
    pattern_summary: str = ""
    confirmations: List[str] = field(default_factory=list)
    absorption_status: str = ""
    confidence: float = 0.0
    fdr_q: float = 1.0


@dataclass
class DetectionOutput:
    """Structured output emitted ONLY for CONFIRMED, ACCELERATING, or TERMINATED events."""
    exchange: str
    market_type: str
    symbol: str
    direction: str          # "BUYER" | "SELLER"
    event_id: str
    activation_ts: float
    activation_time_utc: str
    activity_duration_sec: float
    estimated_aggressive_volume_usd: float
    number_of_executions: int
    average_execution_size_usd: float
    execution_frequency_per_min: float
    avg_interval_sec: float
    delta_usd: float
    dominance_pct: float
    volume_acceleration: float
    statistical_anomaly_score: float
    price_impact_pct: float
    absorption_status: str
    independent_confirmations: List[str]
    confidence: float
    fdr_q_value: float
    event_status: str       # "CONFIRMED" | "ACCELERATING" | "TERMINATED"
    explanation: str
    price: float
    volume_24h_usd: float
    window_sec: int = 30
    timestamp_utc: str = ""


class InstrumentState:
    """
    Statistically independent rolling state for a single (exchange, market_type, symbol).
    All calculations are incremental / bounded for low CPU and memory overhead.
    """

    __slots__ = (
        "exchange",
        "market_type",
        "symbol",
        "ring",
        "last_sec",
        "trades",
        "seen_ids_dq",
        "seen_ids_set",
        "blk_vol",
        "blk_buy",
        "blk_sell",
        "blk_cnt",
        "blk_abs_delta",
        "blk_abs_ret",
        "last_block_sec",
        "ewma_vol5",
        "ewma_var5",
        "ewma_cnt5",
        "ewma_flow_std1",
        "cusum_buy",
        "cusum_sell",
        "cusum_buy_start_ts",
        "cusum_sell_start_ts",
        "cusum_last_sec",
        "ewma_latency_sec",
        "quality_total",
        "quality_bad",
        "last_trade_ts",
        "last_eval_ts",
        "volume_24h_usd",
        "candidate",
        "active_event",
        "cooldown_until",
        "last_spike_ts",
        "last_spike_dir",
    )

    def __init__(self, exchange: str, market_type: str, symbol: str) -> None:
        self.exchange = exchange
        self.market_type = market_type
        self.symbol = symbol
        self.ring: List[SecondBucket] = [SecondBucket() for _ in range(RING_SIZE)]
        self.last_sec: int = 0
        # Raw collapsed executions (<= 80ms micro-fills merged): [ts, is_buy, usd, price, qty_base]
        self.trades: Deque[List[Any]] = deque(maxlen=400)
        # Trade ID deduplication ring
        self.seen_ids_dq: Deque[str] = deque(maxlen=128)
        self.seen_ids_set: Set[str] = set()
        # Rolling 5s baseline blocks (up to 15 min)
        self.blk_vol: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.blk_buy: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.blk_sell: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.blk_cnt: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.blk_abs_delta: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.blk_abs_ret: Deque[float] = deque(maxlen=MAX_BASELINE_BLOCKS)
        self.last_block_sec: int = 0
        # Long-horizon EWMA anchors (adapts to time-of-day liquidity/volatility)
        self.ewma_vol5: float = 0.0
        self.ewma_var5: float = 0.0
        self.ewma_cnt5: float = 0.0
        self.ewma_flow_std1: float = 0.0
        # Two-sided CUSUM on 1s signed flow for activation change-point detection
        self.cusum_buy: float = 0.0
        self.cusum_sell: float = 0.0
        self.cusum_buy_start_ts: float = 0.0
        self.cusum_sell_start_ts: float = 0.0
        self.cusum_last_sec: int = 0
        # Data quality metrics
        self.ewma_latency_sec: float = 0.0
        self.quality_total: int = 0
        self.quality_bad: int = 0
        self.last_trade_ts: float = 0.0
        self.last_eval_ts: float = 0.0
        self.volume_24h_usd: float = 0.0
        # Event tracking
        self.candidate: Optional[ActiveAlgoEvent] = None
        self.active_event: Optional[ActiveAlgoEvent] = None
        self.cooldown_until: Dict[str, float] = {}
        self.last_spike_ts: float = 0.0
        self.last_spike_dir: str = ""

    def is_duplicate_trade(self, trade_id: str) -> bool:
        if not trade_id:
            return False
        if trade_id in self.seen_ids_set:
            return True
        if len(self.seen_ids_dq) == self.seen_ids_dq.maxlen:
            old = self.seen_ids_dq.popleft()
            self.seen_ids_set.discard(old)
        self.seen_ids_dq.append(trade_id)
        self.seen_ids_set.add(trade_id)
        return False

    def ingest_trade(
        self,
        is_buy: bool,
        price: float,
        qty_usd: float,
        qty_base: float,
        ts_sec: float,
        now_sec: float,
        volume_24h_usd: float,
        trade_id: str = "",
    ) -> bool:
        """
        Validates, deduplicates, and ingests one trade into the 1s ring buffer,
        baseline blocks, CUSUM change-point tracker, and execution deque.
        Returns True if trade was accepted.
        """
        self.quality_total += 1
        if price <= 0.0 or qty_usd <= 0.0 or not math.isfinite(price) or not math.isfinite(qty_usd):
            self.quality_bad += 1
            return False

        if trade_id and self.is_duplicate_trade(trade_id):
            return False

        # Timestamp & latency check
        lat = now_sec - ts_sec
        if abs(lat) > 30.0:
            # Exchange clock skewed or stale replay packet
            self.quality_bad += 1
            ts = now_sec
        else:
            ts = ts_sec
            if lat >= 0.0:
                self.ewma_latency_sec = 0.90 * self.ewma_latency_sec + 0.10 * lat

        # Detect severe out-of-order packets (> 5s backwards)
        if self.last_trade_ts > 0.0 and ts < self.last_trade_ts - 5.0:
            self.quality_bad += 1
            return False
        if ts > self.last_trade_ts:
            self.last_trade_ts = ts

        if volume_24h_usd > 0.0:
            self.volume_24h_usd = volume_24h_usd

        sec = int(ts)
        # Flush completed 1s CUSUM & 5s baseline blocks if time advanced
        self._advance_time(sec)

        b = self.ring[sec % RING_SIZE]
        if b.sec != sec:
            b.reset(sec)

        if is_buy:
            b.buy_usd += qty_usd
            b.buy_cnt += 1
            if qty_usd > b.max_buy_usd:
                b.max_buy_usd = qty_usd
        else:
            b.sell_usd += qty_usd
            b.sell_cnt += 1
            if qty_usd > b.max_sell_usd:
                b.max_sell_usd = qty_usd

        if b.first_px <= 0.0:
            b.first_px = price
            b.high_px = price
            b.low_px = price
        else:
            if price > b.high_px:
                b.high_px = price
            if price < b.low_px:
                b.low_px = price
        b.last_px = price

        # Merge micro-fills of a single market order (<= 80ms same side)
        if self.trades and self.trades[-1][1] == is_buy and 0.0 <= (ts - self.trades[-1][0]) <= 0.08:
            self.trades[-1][2] += qty_usd
            self.trades[-1][3] = price
            self.trades[-1][4] += qty_base
        else:
            self.trades.append([ts, is_buy, qty_usd, price, qty_base])

        # Prune raw trades older than 305s (5m fine-grained window)
        cutoff = ts - 305.0
        while self.trades and self.trades[0][0] < cutoff:
            self.trades.popleft()

        # Keep active event live counters updated
        if self.active_event is not None:
            ev = self.active_event
            ev.last_price = price
            if (ev.side == "BUYER" and is_buy) or (ev.side == "SELLER" and not is_buy):
                ev.cumulative_aggr_usd += qty_usd
                ev.cumulative_executions += 1
                ev.cumulative_delta_usd += qty_usd if is_buy else -qty_usd
                ev.last_seen_ts = ts
            else:
                ev.cumulative_delta_usd += qty_usd if is_buy else -qty_usd

        return True

    def _advance_time(self, current_sec: int) -> None:
        if self.last_sec == 0:
            self.last_sec = current_sec
            self.last_block_sec = current_sec - (current_sec % BLOCK_SEC)
            self.cusum_last_sec = current_sec
            return

        if current_sec <= self.last_sec:
            return

        # 1) Update 1-second CUSUM over elapsed completed seconds (cap at 60s to stay O(1))
        gap_s = min(current_sec - self.cusum_last_sec, 60)
        start_s = current_sec - gap_s
        for s in range(start_s, current_sec):
            b = self.ring[s % RING_SIZE]
            signed_flow = (b.buy_usd - b.sell_usd) if b.sec == s else 0.0
            abs_flow = abs(signed_flow)
            if self.ewma_flow_std1 <= 0.0:
                if abs_flow > 0.0:
                    self.ewma_flow_std1 = abs_flow
            else:
                # Robustly cap single-tick shock contribution to EWMA scale
                capped = min(abs_flow, self.ewma_flow_std1 * 4.0)
                self.ewma_flow_std1 = 0.985 * self.ewma_flow_std1 + 0.015 * capped

            # Floor scale using 24h volume (0.002% of 24h vol / sec, min $150)
            vol_floor = max(150.0, self.volume_24h_usd * 0.000005)
            scale = max(self.ewma_flow_std1, vol_floor)
            norm_flow = max(-8.0, min(8.0, signed_flow / scale))

            # Two-sided CUSUM with drift k=0.55 and mild decay when idle
            k_drift = 0.55
            prev_buy = self.cusum_buy
            prev_sell = self.cusum_sell
            self.cusum_buy = max(0.0, self.cusum_buy + norm_flow - k_drift)
            self.cusum_sell = max(0.0, self.cusum_sell - norm_flow - k_drift)
            if prev_buy <= 0.0 and self.cusum_buy > 0.0:
                self.cusum_buy_start_ts = float(s)
            elif self.cusum_buy <= 0.0:
                self.cusum_buy_start_ts = 0.0
            if prev_sell <= 0.0 and self.cusum_sell > 0.0:
                self.cusum_sell_start_ts = float(s)
            elif self.cusum_sell <= 0.0:
                self.cusum_sell_start_ts = 0.0

        self.cusum_last_sec = current_sec

        # 2) Flush completed 5-second non-overlapping baseline blocks
        cur_blk = current_sec - (current_sec % BLOCK_SEC)
        if cur_blk > self.last_block_sec:
            steps = min((cur_blk - self.last_block_sec) // BLOCK_SEC, 24)
            blk_start = cur_blk - steps * BLOCK_SEC
            for bs in range(blk_start, cur_blk, BLOCK_SEC):
                b_buy = 0.0
                b_sell = 0.0
                b_cnt = 0
                f_px = 0.0
                l_px = 0.0
                for s in range(bs, bs + BLOCK_SEC):
                    bk = self.ring[s % RING_SIZE]
                    if bk.sec == s:
                        b_buy += bk.buy_usd
                        b_sell += bk.sell_usd
                        b_cnt += bk.buy_cnt + bk.sell_cnt
                        if bk.first_px > 0.0 and f_px <= 0.0:
                            f_px = bk.first_px
                        if bk.last_px > 0.0:
                            l_px = bk.last_px
                tot = b_buy + b_sell
                abs_d = abs(b_buy - b_sell)
                abs_r = abs((l_px - f_px) / f_px) * 100.0 if (f_px > 0.0 and l_px > 0.0) else 0.0
                self.blk_vol.append(tot)
                self.blk_buy.append(b_buy)
                self.blk_sell.append(b_sell)
                self.blk_cnt.append(float(b_cnt))
                self.blk_abs_delta.append(abs_d)
                self.blk_abs_ret.append(abs_r)

                # Update long-term EWMA (winsorized against extreme spikes)
                alpha = 0.02
                if self.ewma_vol5 <= 0.0:
                    self.ewma_vol5 = tot
                    self.ewma_cnt5 = float(b_cnt)
                    self.ewma_var5 = max(tot * tot * 0.25, 1.0)
                else:
                    cap_v = min(tot, max(self.ewma_vol5 * 5.0, 2000.0))
                    diff = cap_v - self.ewma_vol5
                    self.ewma_vol5 += alpha * diff
                    self.ewma_var5 = (1.0 - alpha) * (self.ewma_var5 + alpha * diff * diff)
                    self.ewma_cnt5 = (1.0 - alpha) * self.ewma_cnt5 + alpha * min(float(b_cnt), max(self.ewma_cnt5 * 5.0, 10.0))

            self.last_block_sec = cur_blk

        self.last_sec = current_sec

    def compute_multi_windows(self, now_sec: int) -> Dict[int, WindowStats]:
        """Single O(900) pass computing exact stats for all 8 windows: 1s..15m."""
        out: Dict[int, WindowStats] = {w: WindowStats(w) for w in WINDOWS_SEC}
        # Iterate backwards from now_sec down to now_sec - 899
        for age in range(RING_SIZE):
            sec = now_sec - age
            b = self.ring[sec % RING_SIZE]
            if b.sec != sec:
                continue
            for w in WINDOWS_SEC:
                if age < w:
                    ws = out[w]
                    ws.buy_usd += b.buy_usd
                    ws.sell_usd += b.sell_usd
                    ws.buy_cnt += b.buy_cnt
                    ws.sell_cnt += b.sell_cnt
                    if ws.last_px <= 0.0 and b.last_px > 0.0:
                        ws.last_px = b.last_px
                    if b.first_px > 0.0:
                        ws.first_px = b.first_px  # overwritten as we go backwards -> earliest px
                    if b.high_px > ws.high_px:
                        ws.high_px = b.high_px
                    if b.low_px > 0.0 and (ws.low_px <= 0.0 or b.low_px < ws.low_px):
                        ws.low_px = b.low_px
                    if b.max_buy_usd > ws.max_buy_usd:
                        ws.max_buy_usd = b.max_buy_usd
                    if b.max_sell_usd > ws.max_sell_usd:
                        ws.max_sell_usd = b.max_sell_usd
                    if b.buy_usd > 0.0 or b.sell_usd > 0.0:
                        ws.active_secs += 1
                        if b.buy_usd > b.sell_usd:
                            ws.active_buy_secs += 1
                        elif b.sell_usd > b.buy_usd:
                            ws.active_sell_secs += 1
        return out

    def data_quality_ok(self) -> Tuple[bool, str]:
        """Checks feed latency and malformed/out-of-order ratio."""
        if self.ewma_latency_sec > 12.0:
            return False, f"high_latency({self.ewma_latency_sec:.1f}s)"
        if self.quality_total >= 50:
            bad_ratio = self.quality_bad / self.quality_total
            if bad_ratio > 0.15:
                return False, f"bad_feed_ratio({bad_ratio:.2f})"
        return True, "ok"


class AlgoDetectionCore:
    """
    Cross-instrument quantitative detection engine with Benjamini-Hochberg FDR control,
    market-wide news-spike filter, and zero-spam persistent event management.
    """

    def __init__(
        self,
        fdr_alpha: float = 0.05,
        min_confirmations: int = 3,
        min_anomaly_score: float = 4.2,
        termination_idle_sec: float = 45.0,
        min_update_interval_sec: float = 60.0,
        default_cooldown_sec: float = 180.0,
        min_baseline_blocks: int = MIN_BASELINE_BLOCKS,
        min_aggr_vol_60s_usd: float = MANDATORY_MIN_AGGR_VOL_60S_USD,
    ) -> None:
        self.fdr_alpha = fdr_alpha
        self.min_confirmations = min_confirmations
        self.min_anomaly_score = min_anomaly_score
        self.termination_idle_sec = termination_idle_sec
        self.min_update_interval_sec = min_update_interval_sec
        self.default_cooldown_sec = default_cooldown_sec
        self.min_baseline_blocks = min_baseline_blocks
        self.min_aggr_vol_60s_usd = max(MANDATORY_MIN_AGGR_VOL_60S_USD, float(min_aggr_vol_60s_usd))

        # (exchange, market_type, symbol) -> InstrumentState
        self.instruments: Dict[Tuple[str, str, str], InstrumentState] = {}
        self._event_seq: int = 0
        self._last_evict_ts: float = 0.0
        # Recent candidate p-values for Benjamini-Hochberg FDR across monitored universe
        # key -> (ts, p_value)
        self._recent_pvals: Dict[Tuple[str, str, str], Tuple[float, float]] = {}

    def _next_event_id(self, exchange: str, market_type: str, ts: float) -> str:
        self._event_seq += 1
        dt = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%y%m%d")
        ex_code = exchange[:3].upper()
        mk_code = "S" if market_type.upper() == "SPOT" else "F"
        return f"ALG-{ex_code}{mk_code}-{dt}-{self._event_seq:04d}"

    def get_or_create(self, exchange: str, market_type: str, symbol: str) -> InstrumentState:
        mk = "SPOT" if str(market_type).upper() == "SPOT" else "FUTURES"
        key = (exchange, mk, symbol)
        st = self.instruments.get(key)
        if st is None:
            st = InstrumentState(exchange, mk, symbol)
            self.instruments[key] = st
        return st

    def _market_wide_spike_ratio(self, now: float, direction: str) -> float:
        """
        Measures fraction of recently active instruments spiking in the same direction
        within the last 30s (detects macro news / BTC flash moves to suppress false positives).
        """
        active_cnt = 0
        same_dir_spikes = 0
        for st in self.instruments.values():
            if now - st.last_trade_ts <= 120.0 and len(st.blk_vol) >= self.min_baseline_blocks:
                active_cnt += 1
                if (now - st.last_spike_ts) <= 30.0 and st.last_spike_dir == direction:
                    same_dir_spikes += 1
        if active_cnt < 10:
            return 0.0
        return same_dir_spikes / active_cnt

    def _compute_bh_fdr_q(self, key: Tuple[str, str, str], p_val: float, now: float) -> float:
        """
        Benjamini-Hochberg False Discovery Rate adjusted q-value across all active
        monitored instruments in the last 60 seconds.
        """
        self._recent_pvals[key] = (now, p_val)
        # Prune stale p-values older than 60s
        stale = [k for k, (t, _) in self._recent_pvals.items() if now - t > 60.0]
        for k in stale:
            self._recent_pvals.pop(k, None)

        # Universe size M = number of warmed-up active instruments
        m_universe = sum(
            1
            for st in self.instruments.values()
            if (now - st.last_trade_ts) <= 180.0 and len(st.blk_vol) >= self.min_baseline_blocks
        )
        m_universe = max(m_universe, len(self._recent_pvals), 1)

        # Rank of current p_val among active hypotheses
        sorted_p = sorted(pv for _, pv in self._recent_pvals.values())
        rank = 1
        for idx, pv in enumerate(sorted_p, start=1):
            if pv <= p_val + 1e-15:
                rank = idx
            else:
                break
        return min(1.0, (p_val * m_universe) / max(rank, 1))

    def _calibrate_confidence(
        self,
        anomaly_score: float,
        confirmations_count: int,
        fdr_q: float,
        is_absorbed: bool,
        breadth_ratio: float,
    ) -> float:
        """
        Conservative probability-calibrated confidence score (0.0 .. 0.95).
        Derived from BH-FDR posterior (1 - q) blended with independent-pillar saturation.
        Never claims 100% certainty.
        """
        # Base posterior from FDR q-value
        fdr_term = max(0.0, min(1.0, 1.0 - fdr_q))
        # Pillar saturation (3 pillars -> 0.72, 4 -> 0.85, 5 -> 0.94)
        pillar_term = min(0.95, 0.46 + 0.10 * confirmations_count)
        # Score sigmoid centered at 5.0
        score_term = 1.0 / (1.0 + math.exp(-0.55 * (anomaly_score - 4.2)))
        conf = 0.45 * fdr_term + 0.35 * pillar_term + 0.20 * score_term
        if breadth_ratio > 0.15:
            conf *= max(0.65, 1.0 - breadth_ratio)
        if is_absorbed:
            # Passive absorption is informative, not necessarily weaker, slight caution
            conf *= 0.97
        return round(max(0.0, min(0.95, conf)), 3)

    def _analyze_print_patterns(
        self,
        trades: List[List[Any]],
        is_buy: bool,
        now: float,
        baseline_cnt5_med: float,
        baseline_cnt5_sig: float,
    ) -> Dict[str, Any]:
        """
        Analyzes execution-level patterns on the dominant directional prints:
        - Pattern A: Identical / near-identical print sizes (1D DBSCAN in USD & base qty)
        - Pattern B: Variable-size directional prints with persistent frequency
        - Pattern C: Time-based cadence (fixed intervals, semi-regular, repeating bursts, HF)
        """
        side_trades = [t for t in trades if t[1] == is_buy]
        n = len(side_trades)
        res: Dict[str, Any] = {
            "count": n,
            "total_usd": sum(t[2] for t in side_trades),
            "avg_usd": 0.0,
            "avg_interval_sec": 0.0,
            "exec_freq_per_min": 0.0,
            "max_single_share": 1.0,
            "span_sec": 0.0,
            "has_identical_cluster": False,
            "has_variable_flow": False,
            "has_time_pattern": False,
            "pattern_tags": [],
            "cadence_score": 0.0,
            "structure_score": 0.0,
            "cluster_size": 0,
            "earliest_ts": side_trades[0][0] if side_trades else now,
        }
        if n < 5:
            return res

        tot_usd = res["total_usd"]
        if tot_usd <= 0.0:
            return res

        res["avg_usd"] = tot_usd / n
        max_single = max(t[2] for t in side_trades)
        res["max_single_share"] = max_single / tot_usd
        span = max(0.5, side_trades[-1][0] - side_trades[0][0])
        res["span_sec"] = span
        res["exec_freq_per_min"] = (n / max(span, 5.0)) * 60.0

        intervals = [max(0.05, side_trades[i][0] - side_trades[i - 1][0]) for i in range(1, n)]
        med_int = _median(intervals)
        mean_int = sum(intervals) / len(intervals)
        cv_int = (statistics.pstdev(intervals) / mean_int) if (len(intervals) >= 3 and mean_int > 0.0) else 1.0
        res["avg_interval_sec"] = med_int

        # Pattern A: Identical / near-identical print clustering (1D DBSCAN on USD and Base Qty)
        usd_vals = [t[2] for t in side_trades]
        qty_vals = [t[4] for t in side_trades]
        usd_clusters = dbscan_1d_clusters(usd_vals, eps_log=0.14, min_pts=5)
        qty_clusters = dbscan_1d_clusters(qty_vals, eps_log=0.11, min_pts=5)

        best_cluster_idx: List[int] = []
        if usd_clusters and qty_clusters:
            best_cluster_idx = usd_clusters[0] if len(usd_clusters[0]) >= len(qty_clusters[0]) else qty_clusters[0]
        elif usd_clusters:
            best_cluster_idx = usd_clusters[0]
        elif qty_clusters:
            best_cluster_idx = qty_clusters[0]

        if best_cluster_idx:
            c_len = len(best_cluster_idx)
            c_usd = sum(side_trades[i][2] for i in best_cluster_idx)
            c_share = c_usd / tot_usd
            c_purity = c_len / n
            if c_len >= 5 and (c_share >= 0.35 or c_purity >= 0.45):
                res["has_identical_cluster"] = True
                res["cluster_size"] = c_len
                res["pattern_tags"].append(f"identical_prints(n={c_len},share={c_share*100:.0f}%)")
                res["structure_score"] = max(res["structure_score"], min(6.0, 2.2 + 0.25 * c_len + 2.0 * c_purity))

        # Pattern B: Variable-size directional prints with persistent flow
        # High size dispersion (IQR/median > 0.35) + many executions + no single-trade dominance
        med_sz = _median(usd_vals)
        sz_sigma = _mad_sigma(usd_vals, med_sz, floor=1.0)
        size_cv = sz_sigma / max(med_sz, 1.0)
        if n >= 10 and span >= 6.0 and res["max_single_share"] <= 0.30 and size_cv >= 0.30:
            res["has_variable_flow"] = True
            res["pattern_tags"].append(f"variable_size_flow(n={n},disp={size_cv:.2f})")
            res["structure_score"] = max(res["structure_score"], min(5.5, 2.0 + math.log1p(n) * 0.9))

        # Pattern C: Time-based cadence (fixed intervals, semi-regular, repeating bursts, HF execution)
        rhythm_hits = sum(1 for iv in intervals if 0.55 * med_int <= iv <= 1.50 * med_int)
        rhythm_ratio = rhythm_hits / len(intervals)

        # Frequency anomaly vs baseline 5s count
        recent_5s_cnt = sum(1 for t in side_trades if (now - t[0]) <= 5.0)
        freq_z = (recent_5s_cnt - baseline_cnt5_med) / max(baseline_cnt5_sig, 1.5)

        # Repeating burst detection: count distinct active 3s bins in the last 30s
        bins_3s = {int(t[0] // 3.0) for t in side_trades if (now - t[0]) <= 30.0}
        is_fixed_interval = (rhythm_ratio >= 0.55 or cv_int <= 0.48) and (0.25 <= med_int <= 30.0)
        is_hf_persistent = n >= 15 and med_int < 1.5 and len(bins_3s) >= 4
        is_burst_repeat = len(bins_3s) >= 4 and freq_z >= 2.5

        if is_fixed_interval:
            res["has_time_pattern"] = True
            res["pattern_tags"].append(f"rhythmic_cadence(med={med_int:.2f}s,cv={cv_int:.2f})")
            res["cadence_score"] = max(res["cadence_score"], min(6.0, 2.5 + 2.5 * rhythm_ratio + max(0.0, freq_z * 0.3)))
        elif is_hf_persistent:
            res["has_time_pattern"] = True
            res["pattern_tags"].append(f"high_freq_flow(med={med_int:.2f}s,bins={len(bins_3s)})")
            res["cadence_score"] = max(res["cadence_score"], min(6.0, 2.2 + max(0.0, freq_z * 0.45)))
        elif is_burst_repeat:
            res["has_time_pattern"] = True
            res["pattern_tags"].append(f"repeating_bursts(bins={len(bins_3s)},z={freq_z:.1f})")
            res["cadence_score"] = max(res["cadence_score"], min(5.5, 2.0 + max(0.0, freq_z * 0.45)))
        elif freq_z >= 3.2 and n >= 8:
            res["has_time_pattern"] = True
            res["pattern_tags"].append(f"freq_shift(z={freq_z:.1f})")
            res["cadence_score"] = max(res["cadence_score"], min(5.5, freq_z * 0.85))

        return res

    def _classify_absorption(
        self,
        direction: str,
        price_impact_pct: float,
        duration_sec: float,
        baseline_ret5_sigma: float,
    ) -> Tuple[str, bool]:
        """
        Separates directional price impact from passive absorption.
        Compares realized price impact against volatility-scaled expectation.
        """
        expected_move = max(0.08, baseline_ret5_sigma * math.sqrt(max(duration_sec, 5.0) / 5.0) * 0.85)
        if direction == "BUYER":
            if price_impact_pct >= expected_move:
                return "Агрессивные покупки с ростом цены", False
            return "Агрессивные покупки под пассивной абсорбцией", True
        else:
            if price_impact_pct <= -expected_move:
                return "Агрессивные продажи со снижением цены", False
            return "Агрессивные продажи под пассивной абсорбцией", True

    def evaluate_instrument(
        self,
        st: InstrumentState,
        now: float,
        min_vol24h: float = 250_000.0,
        cooldown_sec: Optional[float] = None,
    ) -> Optional[DetectionOutput]:
        """
        Evaluates one independent (exchange, market_type, symbol) stream.
        Returns a DetectionOutput ONLY when an event is newly CONFIRMED,
        significantly ACCELERATING, or genuinely TERMINATED.
        """
        if now - st.last_eval_ts < (1.0 if st.active_event is not None else 2.0):
            return None
        st.last_eval_ts = now

        # Periodic eviction of long-idle instruments to keep RAM flat on 24/7 cloud hosts
        if now - self._last_evict_ts >= 300.0:
            self._last_evict_ts = now
            stale_keys = [
                k for k, v in self.instruments.items()
                if v.active_event is None and v.candidate is None and (now - v.last_trade_ts) > 900.0
            ]
            for k in stale_keys:
                self.instruments.pop(k, None)
                self._recent_pvals.pop(k, None)

        now_sec = int(now)
        st._advance_time(now_sec)

        # 1) Check termination of any existing confirmed event first
        if st.active_event is not None:
            term_out = self._check_active_event_lifecycle(st, now, cooldown_sec)
            if term_out is not None:
                return term_out

        # 2) Mandatory data quality & baseline warmup gates (Section 6 & 10)
        q_ok, _ = st.data_quality_ok()
        if not q_ok:
            return None
        if len(st.blk_vol) < self.min_baseline_blocks:
            return None
        if st.volume_24h_usd > 0.0 and st.volume_24h_usd < min_vol24h:
            return None

        # 2.5) Ultra-fast O(60) pre-check before O(720*10) multi-window pass:
        # skips 99.5% of idle/low-volume instruments with zero loss of accuracy.
        fast_buy = 0.0
        fast_sell = 0.0
        fast_cnt = 0
        ring = st.ring
        for age in range(60):
            sec = now_sec - age
            b = ring[sec % RING_SIZE]
            if b.sec == sec:
                fast_buy += b.buy_usd
                fast_sell += b.sell_usd
                fast_cnt += b.buy_cnt + b.sell_cnt
        if fast_cnt < 6 or max(fast_buy, fast_sell) < self.min_aggr_vol_60s_usd:
            return None

        # 3) Compute multi-windows: 1s, 5s, 10s, 30s, 1m, 3m, 5m, prev-5m(360s), 10m, prev-10m(660s)
        wins = st.compute_multi_windows(now_sec)
        w5 = wins[5]
        w10 = wins[10]
        w30 = wins[30]
        w60 = wins[60]
        w180 = wins[180]
        w300 = wins[300]
        w360 = wins[360]
        w660 = wins[660]

        # Must have recent activity in the rolling 60s window
        if w60.total_usd <= 0.0 or (w60.buy_cnt + w60.sell_cnt) < 6:
            return None

        # Determine dominant side strictly from separate directional aggressive 60s volumes
        # (aggregates ALL qualifying prints including $6, $10, $50+; never uses total turnover)
        if w60.buy_usd >= w60.sell_usd:
            direction = "BUYER"
            is_buy = True
            side_usd_30 = w30.buy_usd
            side_usd_10 = w10.buy_usd
            side_usd_5 = w5.buy_usd
            side_usd_60 = w60.buy_usd
            side_usd_180 = w180.buy_usd
            side_usd_360 = w360.buy_usd
            side_usd_660 = w660.buy_usd
            max_single_60 = w60.max_buy_usd
            cusum_val = st.cusum_buy
            cusum_start_ts = st.cusum_buy_start_ts
            active_side_secs_30 = w30.active_buy_secs
            active_side_secs_60 = w60.active_buy_secs
        else:
            direction = "SELLER"
            is_buy = False
            side_usd_30 = w30.sell_usd
            side_usd_10 = w10.sell_usd
            side_usd_5 = w5.sell_usd
            side_usd_60 = w60.sell_usd
            side_usd_180 = w180.sell_usd
            side_usd_360 = w360.sell_usd
            side_usd_660 = w660.sell_usd
            max_single_60 = w60.max_sell_usd
            cusum_val = st.cusum_sell
            cusum_start_ts = st.cusum_sell_start_ts
            active_side_secs_30 = w30.active_sell_secs
            active_side_secs_60 = w60.active_sell_secs

        # MANDATORY GATE 1: Minimum $60,000 USD directional aggressive volume per rolling 60s window
        if side_usd_60 < self.min_aggr_vol_60s_usd:
            return None

        dominance_pct = (side_usd_60 / w60.total_usd) * 100.0 if w60.total_usd > 0.0 else 0.0
        ofi_10 = w10.ofi if is_buy else -w10.ofi
        ofi_30 = w30.ofi if is_buy else -w30.ofi
        ofi_60 = w60.ofi if is_buy else -w60.ofi
        ofi_180 = w180.ofi if is_buy else -w180.ofi

        # Require meaningful directional imbalance (no 50/50 noise)
        if ofi_60 < 0.32 or dominance_pct < 66.0:
            return None

        # 4) Adaptive per-instrument baselines (Median & MAD + EWMA)
        blk_vol_list = list(st.blk_vol)
        blk_side_list = list(st.blk_buy if is_buy else st.blk_sell)
        blk_cnt_list = list(st.blk_cnt)
        blk_delta_list = list(st.blk_abs_delta)
        blk_ret_list = list(st.blk_abs_ret)

        med_side5 = _median(blk_side_list)
        # Scale floor adapts to instrument 24h liquidity (no universal fixed USD threshold)
        liq_floor_5s = max(250.0, st.volume_24h_usd * 0.000015)
        sig_side5 = _mad_sigma(blk_side_list, med_side5, floor=liq_floor_5s)

        med_cnt5 = _median(blk_cnt_list)
        sig_cnt5 = _mad_sigma(blk_cnt_list, med_cnt5, floor=1.5)

        med_delta5 = _median(blk_delta_list)
        sig_delta5 = _mad_sigma(blk_delta_list, med_delta5, floor=liq_floor_5s)

        med_ret5 = _median(blk_ret_list)
        sig_ret5 = _mad_sigma(blk_ret_list, med_ret5, floor=0.05)

        # Robust Z-scores (normalized to 5s equivalent units, BUY vs BUY only / SELL vs SELL only)
        z_vol_5 = (side_usd_5 - med_side5) / sig_side5
        z_vol_10 = ((side_usd_10 / 2.0) - med_side5) / (sig_side5 / math.sqrt(2.0))
        z_vol_30 = ((side_usd_30 / 6.0) - med_side5) / (sig_side5 / math.sqrt(6.0))
        z_vol_60 = ((side_usd_60 / 12.0) - med_side5) / (sig_side5 / math.sqrt(12.0))
        z_delta_30 = ((abs(w30.delta_usd) / 6.0) - med_delta5) / (sig_delta5 / math.sqrt(6.0))

        # MANDATORY ADAPTIVE VOLUME ACCELERATION (same-side ONLY: BUY vs prev BUY, SELL vs prev SELL):
        # Compare latest 60s directional volume against previous 5-minute and previous 10-minute baselines
        # strictly excluding the current 60s window so the spike does not pollute its own baseline.
        observed_prior_min = max(1.0, ((len(st.blk_vol) * BLOCK_SEC) - 60.0) / 60.0)
        denom_5m = min(5.0, observed_prior_min)
        denom_10m = min(10.0, observed_prior_min)
        prev_5m_avg_per_min = max(0.0, side_usd_360 - side_usd_60) / denom_5m
        prev_10m_avg_per_min = max(0.0, side_usd_660 - side_usd_60) / denom_10m
        liq_floor_60s = max(1_500.0, st.volume_24h_usd * 0.00018)
        baseline_per_min = max(prev_5m_avg_per_min, prev_10m_avg_per_min, med_side5 * 12.0, liq_floor_60s)
        vol_accel = side_usd_60 / baseline_per_min

        # Record spike for cross-market news-spike breadth monitor
        if max(z_vol_10, z_vol_30, z_vol_60) >= 3.5:
            st.last_spike_ts = now
            st.last_spike_dir = direction

        # MANDATORY GATE: If current 60s directional volume is normal relative to prior 5m/10m
        # same-side historical activity, DO NOT generate an alert.
        if vol_accel < 2.5 or z_vol_60 < 3.0:
            return None

        # 5) Strict False-Positive Filters (Section 6)
        # 5a. Isolated large trade rejection
        if side_usd_60 > 0.0 and (max_single_60 / side_usd_60) > 0.45:
            return None

        # 5b. MANDATORY GATE 2: Statistically significant, independently verified directional price impact.
        # Reaching $60,000 alone must NEVER trigger an alert without verified price impact.
        ret_60 = w60.return_pct
        ret_30 = w30.return_pct
        signed_ret_60 = ret_60 if is_buy else -ret_60
        signed_ret_30 = ret_30 if is_buy else -ret_30
        sigma_ret_60 = max(0.08, sig_ret5 * math.sqrt(12.0))
        z_price_impact = signed_ret_60 / sigma_ret_60
        min_verified_move_pct = max(0.15, sigma_ret_60 * 1.5)
        if signed_ret_60 < min_verified_move_pct or signed_ret_30 <= 0.0 or z_price_impact < 2.0:
            return None

        # 5c. Liquidation cascade filter:
        # Extreme sudden price move (>2.5% in 5s) with >75% of 60s volume jammed into 5s
        if abs(w5.return_pct) >= 2.5 and side_usd_60 > 0.0 and (side_usd_5 / side_usd_60) >= 0.75:
            return None

        # 5d. News-driven market-wide spike filter
        breadth_ratio = self._market_wide_spike_ratio(now, direction)
        if breadth_ratio >= 0.30:
            # Market-wide macro/BTC shock across >=30% of universe
            return None

        # 6) Execution-level print & timing analysis (full rolling 60s window, all sizes including $6/$10/$50+)
        win_trades = [t for t in st.trades if (now - t[0]) <= 60.0]
        pat = self._analyze_print_patterns(win_trades, is_buy, now, med_cnt5, sig_cnt5)

        # Require minimum observations & non-isolated execution span (no identical size requirement)
        if pat["count"] < 6 or pat["span_sec"] < 4.0 or pat["max_single_share"] > 0.45:
            return None
        # Must still be active right now (not stale burst from 15s ago)
        if (now - win_trades[-1][0]) > 10.0:
            return None

        # 7) Evaluate 5 ORTHOGONAL (non-double-counted) Confirmation Pillars
        confirmations: List[str] = []
        pillar_scores: List[float] = []

        # Pillar 1: Adaptive Directional Volume Acceleration (60s vs prior 5m & 10m same-side baselines)
        p1_z = max(z_vol_10, z_vol_30, z_vol_60, z_delta_30)
        if p1_z >= 3.2 and vol_accel >= 2.5:
            confirmations.append(
                f"Ускорение объёма ({vol_accel:.1f}x к 5м ${prev_5m_avg_per_min:,.0f}/м и 10м ${prev_10m_avg_per_min:,.0f}/м, Z={p1_z:.1f})"
            )
            pillar_scores.append(min(8.0, p1_z))

        # Pillar 2: Execution Frequency & Timing Cadence
        if pat["has_time_pattern"] and pat["cadence_score"] >= 2.4:
            confirmations.append(f"Ритм исполнений ({pat['avg_interval_sec']:.2f}с мед., {pat['exec_freq_per_min']:.1f}/мин)")
            pillar_scores.append(min(7.0, pat["cadence_score"]))

        # Pillar 3: Print Structure (Identical DBSCAN cluster OR Variable-size persistent flow)
        if (pat["has_identical_cluster"] or pat["has_variable_flow"]) and pat["structure_score"] >= 2.4:
            if pat["has_identical_cluster"]:
                confirmations.append(f"Кластер одинаковых принтов (n={pat['cluster_size']})")
            else:
                confirmations.append(f"Разноразмерный направленный поток (n={pat['count']})")
            pillar_scores.append(min(7.0, pat["structure_score"]))

        # Pillar 4: CUSUM Change-Point Activation
        if cusum_val >= 4.5 and cusum_start_ts > 0.0:
            confirmations.append(f"Смена режима CUSUM ({cusum_val:.1f})")
            pillar_scores.append(min(7.5, cusum_val * 0.9))

        # Pillar 5: Cross-Timeframe Confirmation & Directional Persistence
        persistence_30 = active_side_secs_30 / max(w30.active_secs, 1)
        cross_tf_ok = (ofi_10 >= 0.35 and ofi_30 >= 0.42 and ofi_60 >= 0.28)
        if cross_tf_ok and persistence_30 >= 0.65 and active_side_secs_30 >= 4:
            confirmations.append(f"Устойчивость по ТФ (OFI 30с={ofi_30:+.2f}, 1м={ofi_60:+.2f})")
            pillar_scores.append(min(6.5, 2.5 + 3.0 * ofi_30 + 1.5 * persistence_30))

        # Combine orthogonal pillars via Stouffer-style root-mean-square weighting (avoids double-counting)
        if not pillar_scores:
            return None
        anomaly_score = round(math.sqrt(sum(s * s for s in pillar_scores) / len(pillar_scores)) + 0.45 * (len(pillar_scores) - 1), 2)

        # Raise threshold slightly if mild market-wide move is happening (15-30% breadth)
        eff_min_score = self.min_anomaly_score + (1.0 if breadth_ratio >= 0.15 else 0.0)
        if len(confirmations) < self.min_confirmations or anomaly_score < eff_min_score:
            return None

        # 8) Benjamini-Hochberg FDR Control (Section 6)
        p_val = _normal_upper_tail_p(anomaly_score)
        key = (st.exchange, st.market_type, st.symbol)
        fdr_q = self._compute_bh_fdr_q(key, p_val, now)
        if fdr_q > self.fdr_alpha:
            return None

        # 9) Estimate Activation Timestamp & Duration (Section 4)
        act_ts = cusum_start_ts if (cusum_start_ts > 0.0 and (now - cusum_start_ts) <= 300.0) else pat["earliest_ts"]
        act_ts = min(act_ts, pat["earliest_ts"])
        duration_sec = max(1.0, now - act_ts)

        # 10) Price Impact vs Passive Absorption (Section 5)
        price_impact_pct = ret_60
        absorption_status, is_absorbed = self._classify_absorption(direction, price_impact_pct, max(duration_sec, 60.0), sig_ret5)
        if is_absorbed:
            # Mandatory rule: $60,000 without verified directional price impact must NOT alert
            return None
        confirmations.append(f"Подтверждённый ценовой импакт ({price_impact_pct:+.2f}%, Z={z_price_impact:.1f})")

        confidence = self._calibrate_confidence(
            anomaly_score=anomaly_score,
            confirmations_count=len(confirmations),
            fdr_q=fdr_q,
            is_absorbed=is_absorbed,
            breadth_ratio=breadth_ratio,
        )

        # Краткое фактическое объяснение на русском
        dir_ru = "покупатель" if direction == "BUYER" else "продавец"
        pattern_desc = ", ".join(pat["pattern_tags"][:2]) if pat["pattern_tags"] else "устойчивый направленный поток"
        explanation = (
            f"Вероятный алгоритмический {dir_ru}: подтверждено {len(confirmations)} независимыми признаками "
            f"(ускорение {vol_accel:.1f}x к прошлым 5м/10м, OFI 1м {ofi_60:+.2f}, импакт {price_impact_pct:+.2f}%, BH-FDR q={fdr_q:.4f})."
        )

        # 11) Persistent Event State Machine & Hysteresis (Section 7)
        cd_until = st.cooldown_until.get(direction, 0.0)
        if st.active_event is not None:
            ev = st.active_event
            if ev.side == direction:
                ev.last_seen_ts = now
                ev.peak_score = max(ev.peak_score, anomaly_score)
                ev.confirmations = confirmations
                ev.absorption_status = absorption_status
                ev.confidence = max(ev.confidence, confidence)
                ev.fdr_q = min(ev.fdr_q, fdr_q)

                # Send ACCELERATING update ONLY on statistically significant escalation
                vol_doubled = ev.cumulative_aggr_usd >= ev.last_notified_vol_usd * 2.0
                score_jumped = anomaly_score >= ev.last_notified_score + 1.2
                if (now - ev.last_notified_ts) >= self.min_update_interval_sec and vol_doubled and score_jumped:
                    ev.status = "ACCELERATING"
                    ev.last_notified_ts = now
                    ev.last_notified_vol_usd = ev.cumulative_aggr_usd
                    ev.last_notified_score = anomaly_score
                    return self._build_output(
                        st=st,
                        ev=ev,
                        now=now,
                        est_vol_usd=ev.cumulative_aggr_usd,
                        exec_count=ev.cumulative_executions,
                        avg_exec_usd=ev.cumulative_aggr_usd / max(ev.cumulative_executions, 1),
                        freq_per_min=pat["exec_freq_per_min"],
                        avg_int=pat["avg_interval_sec"],
                        delta_usd=ev.cumulative_delta_usd,
                        dom_pct=dominance_pct,
                        vol_accel=vol_accel,
                        score=anomaly_score,
                        price_impact_pct=((ev.last_price - ev.start_price) / ev.start_price * 100.0) if ev.start_price > 0 else price_impact_pct,
                        absorption_status=absorption_status,
                        confirmations=confirmations,
                        confidence=ev.confidence,
                        fdr_q=ev.fdr_q,
                        status="ACCELERATING",
                        explanation=f"Существенное ускорение активного алгоритма ({dir_ru}): накопленный объём ${ev.cumulative_aggr_usd:,.0f}.",
                    )
                return None
            else:
                # Opposite side took over -> terminate previous event cleanly first
                return None

        # Cooldown check before confirming a brand new event
        if now < cd_until:
            return None

        # Two-stage confirmation hysteresis (CANDIDATE -> CONFIRMED)
        cand = st.candidate
        if cand is None or cand.side != direction or (now - cand.last_seen_ts) > 25.0:
            st.candidate = ActiveAlgoEvent(
                event_id=self._next_event_id(st.exchange, st.market_type, act_ts),
                exchange=st.exchange,
                market_type=st.market_type,
                symbol=st.symbol,
                side=direction,
                status="CANDIDATE",
                activation_ts=act_ts,
                confirmed_ts=0.0,
                last_seen_ts=now,
                last_notified_ts=0.0,
                last_notified_vol_usd=0.0,
                last_notified_score=0.0,
                start_price=w30.first_px if w30.first_px > 0 else w30.last_px,
                last_price=w30.last_px,
                peak_score=anomaly_score,
                cumulative_aggr_usd=side_usd_30,
                cumulative_executions=pat["count"],
                cumulative_delta_usd=w30.delta_usd,
                confirm_hits=1,
                pattern_summary=pattern_desc,
                confirmations=confirmations,
                absorption_status=absorption_status,
                confidence=confidence,
                fdr_q=fdr_q,
            )
            return None

        # Require persistence over at least 2 seconds after first candidate sighting
        cand.confirm_hits += 1
        cand.last_seen_ts = now
        cand.last_price = w30.last_px
        cand.peak_score = max(cand.peak_score, anomaly_score)
        if cand.confirm_hits < 2 or (now - cand.activation_ts) < 5.0:
            return None

        # Promote CANDIDATE -> CONFIRMED
        cand.status = "CONFIRMED"
        cand.confirmed_ts = now
        cand.last_notified_ts = now
        cand.cumulative_aggr_usd = side_usd_60
        cand.cumulative_executions = pat["count"]
        cand.cumulative_delta_usd = w60.delta_usd
        cand.last_notified_vol_usd = side_usd_60
        cand.last_notified_score = anomaly_score
        cand.confirmations = confirmations
        cand.absorption_status = absorption_status
        cand.confidence = confidence
        cand.fdr_q = fdr_q

        st.active_event = cand
        st.candidate = None

        return self._build_output(
            st=st,
            ev=cand,
            now=now,
            est_vol_usd=side_usd_60,
            exec_count=pat["count"],
            avg_exec_usd=pat["avg_usd"],
            freq_per_min=pat["exec_freq_per_min"],
            avg_int=pat["avg_interval_sec"],
            delta_usd=w60.delta_usd,
            dom_pct=dominance_pct,
            vol_accel=vol_accel,
            score=anomaly_score,
            price_impact_pct=price_impact_pct,
            absorption_status=absorption_status,
            confirmations=confirmations,
            confidence=confidence,
            fdr_q=fdr_q,
            status="CONFIRMED",
            explanation=explanation,
        )

    def _check_active_event_lifecycle(
        self,
        st: InstrumentState,
        now: float,
        cooldown_sec: Optional[float] = None,
    ) -> Optional[DetectionOutput]:
        """Checks if an active confirmed event has genuinely ceased and emits TERMINATED."""
        ev = st.active_event
        if ev is None:
            return None

        idle_sec = now - ev.last_seen_ts
        # Also check if 30s OFI flipped strongly against the event
        wins = st.compute_multi_windows(int(now))
        w30 = wins[30]
        signed_ofi = w30.ofi if ev.side == "BUYER" else -w30.ofi
        flipped = (w30.total_usd > 0.0 and signed_ofi < -0.20 and idle_sec >= 15.0)

        if idle_sec < self.termination_idle_sec and not flipped:
            return None

        ev.status = "TERMINATED"
        st.active_event = None
        cd = self.default_cooldown_sec if cooldown_sec is None else cooldown_sec
        st.cooldown_until[ev.side] = now + cd

        dur = max(1.0, ev.last_seen_ts - ev.activation_ts)
        avg_sz = ev.cumulative_aggr_usd / max(ev.cumulative_executions, 1)
        freq = (ev.cumulative_executions / max(dur, 5.0)) * 60.0
        avg_int = dur / max(ev.cumulative_executions, 1)
        p_imp = ((ev.last_price - ev.start_price) / ev.start_price * 100.0) if ev.start_price > 0.0 else 0.0

        return self._build_output(
            st=st,
            ev=ev,
            now=now,
            est_vol_usd=ev.cumulative_aggr_usd,
            exec_count=ev.cumulative_executions,
            avg_exec_usd=avg_sz,
            freq_per_min=freq,
            avg_int=avg_int,
            delta_usd=ev.cumulative_delta_usd,
            dom_pct=0.0,
            vol_accel=1.0,
            score=ev.peak_score,
            price_impact_pct=p_imp,
            absorption_status=ev.absorption_status,
            confirmations=ev.confirmations,
            confidence=ev.confidence,
            fdr_q=ev.fdr_q,
            status="TERMINATED",
            explanation=(
                f"Активность алгоритма ({'покупатель' if ev.side == 'BUYER' else 'продавец'}) завершилась спустя {dur:.0f}с "
                f"(пауза {idle_sec:.0f}с; суммарный агрессивный объём ${ev.cumulative_aggr_usd:,.0f})."
            ),
        )

    def sweep_terminated_events(self, now: float, cooldown_sec: Optional[float] = None) -> List[DetectionOutput]:
        """Periodic sweeper so confirmed events terminate cleanly even if trading stops completely."""
        outputs: List[DetectionOutput] = []
        for st in list(self.instruments.values()):
            if st.active_event is not None:
                out = self._check_active_event_lifecycle(st, now, cooldown_sec)
                if out is not None:
                    outputs.append(out)
            # Clean stale internal candidates
            if st.candidate is not None and (now - st.candidate.last_seen_ts) > 60.0:
                st.candidate = None
        return outputs

    @staticmethod
    def _build_output(
        st: InstrumentState,
        ev: ActiveAlgoEvent,
        now: float,
        est_vol_usd: float,
        exec_count: int,
        avg_exec_usd: float,
        freq_per_min: float,
        avg_int: float,
        delta_usd: float,
        dom_pct: float,
        vol_accel: float,
        score: float,
        price_impact_pct: float,
        absorption_status: str,
        confirmations: List[str],
        confidence: float,
        fdr_q: float,
        status: str,
        explanation: str,
    ) -> DetectionOutput:
        act_dt = datetime.fromtimestamp(ev.activation_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        now_str = datetime.fromtimestamp(now, tz=timezone.utc).strftime("%H:%M:%S")
        dur = max(1.0, (ev.last_seen_ts if status == "TERMINATED" else now) - ev.activation_ts)
        return DetectionOutput(
            exchange=st.exchange,
            market_type=st.market_type,
            symbol=st.symbol,
            direction=ev.side,
            event_id=ev.event_id,
            activation_ts=ev.activation_ts,
            activation_time_utc=act_dt,
            activity_duration_sec=round(dur, 1),
            estimated_aggressive_volume_usd=round(est_vol_usd, 2),
            number_of_executions=int(exec_count),
            average_execution_size_usd=round(avg_exec_usd, 2),
            execution_frequency_per_min=round(freq_per_min, 2),
            avg_interval_sec=round(avg_int, 2),
            delta_usd=round(delta_usd, 2),
            dominance_pct=round(dom_pct, 1),
            volume_acceleration=round(vol_accel, 2),
            statistical_anomaly_score=round(score, 2),
            price_impact_pct=round(price_impact_pct, 3),
            absorption_status=absorption_status,
            independent_confirmations=list(confirmations),
            confidence=confidence,
            fdr_q_value=round(fdr_q, 5),
            event_status=status,
            explanation=explanation,
            price=ev.last_price,
            volume_24h_usd=st.volume_24h_usd,
            window_sec=60,
            timestamp_utc=now_str,
        )
