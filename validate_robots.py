"""
Historical Walk-Forward Validation & Shadow-Mode Evaluation Harness
for the Algorithmic Buyer & Seller Detection Engine (Section 9).

Usage (run in Termux / Python 3.9+ with aiohttp installed):
  1) Controlled ground-truth walk-forward benchmark (all 6 algo patterns + FP traps):
       python validate_robots.py --synthetic

  2) Real historical market data replay from public exchange REST APIs:
       python validate_robots.py --fetch --pairs-per-feed 2

  3) Analyze collected real-time Shadow Mode log (shadow_detections.jsonl):
       python validate_robots.py --shadow shadow_detections.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from robots import RobotEngine, RobotEvent, RobotSide


@dataclass
class TradeRecord:
    ts: float
    is_buy: bool
    price: float
    qty_usd: float
    qty_base: float
    trade_id: str


@dataclass
class GroundTruthWindow:
    start_ts: float
    end_ts: float
    side: str          # "BUYER" | "SELLER"
    pattern: str       # pattern label
    regime: str        # liquidity/volatility regime


# ==================== 1. SYNTHETIC WALK-FORWARD BENCHMARK ====================

def _generate_background_trades(
    start_ts: float,
    duration_sec: float,
    base_price: float,
    mean_rate_hz: float,
    mean_usd: float,
    volatility_pct: float,
    rng: random.Random,
) -> List[TradeRecord]:
    trades: List[TradeRecord] = []
    t = start_ts
    px = base_price
    tid = 1
    end_ts = start_ts + duration_sec
    while t < end_ts:
        dt = rng.expovariate(mean_rate_hz)
        t += max(0.05, dt)
        if t >= end_ts:
            break
        is_buy = rng.random() < 0.5
        usd = max(50.0, rng.lognormvariate(math.log(mean_usd), 0.75))
        step = rng.gauss(0.0, volatility_pct / 100.0)
        px = max(base_price * 0.5, px * (1.0 + step))
        trades.append(TradeRecord(t, is_buy, px, usd, usd / px, f"bg-{tid}"))
        tid += 1
    return trades


def _inject_algo_regime(
    start_ts: float,
    duration_sec: float,
    base_price: float,
    side: str,
    pattern: str,
    rng: random.Random,
    tid_prefix: str,
) -> List[TradeRecord]:
    trades: List[TradeRecord] = []
    is_buy = side == "BUYER"
    t = start_ts
    px = base_price
    idx = 0
    end_ts = start_ts + duration_sec

    while t < end_ts:
        idx += 1
        if pattern == "identical_prints":
            dt = rng.uniform(1.8, 2.2)
            usd = rng.uniform(2400.0, 2600.0)
            px *= 1.0 + (0.0003 if is_buy else -0.0003)
        elif pattern == "variable_size_flow":
            dt = rng.uniform(0.7, 2.3)
            usd = rng.uniform(700.0, 5200.0)
            px *= 1.0 + (0.00025 if is_buy else -0.00025)
        elif pattern == "repeating_bursts":
            dt = 0.25 if (idx % 4 != 0) else 3.2
            usd = rng.uniform(1100.0, 2900.0)
            px *= 1.0 + (0.0002 if is_buy else -0.0002)
        elif pattern == "passive_absorption":
            dt = rng.uniform(1.2, 2.0)
            usd = rng.uniform(2200.0, 3200.0)
            # Price stays flat/slightly adverse despite heavy directional buying/selling
            px *= 1.0 + rng.gauss(0.0, 0.00008)
        else:  # combined
            dt = rng.uniform(0.8, 2.8)
            usd = rng.uniform(1000.0, 4800.0)
            px *= 1.0 + (0.0002 if is_buy else -0.0002)

        t += dt
        if t >= end_ts:
            break
        trades.append(TradeRecord(t, is_buy, px, usd, usd / px, f"{tid_prefix}-{idx}"))
    return trades


def _inject_fp_trap(
    start_ts: float,
    base_price: float,
    trap_type: str,
    tid_prefix: str,
) -> List[TradeRecord]:
    """Injects known false-positive traps that MUST be rejected by Section 6 filters."""
    trades: List[TradeRecord] = []
    if trap_type == "isolated_whale":
        trades.append(TradeRecord(start_ts, True, base_price * 1.003, 95000.0, 95000.0 / base_price, f"{tid_prefix}-w1"))
    elif trap_type == "liquidation_cascade":
        # Extreme 3.4% vertical move jammed into 2 seconds
        px = base_price
        for i in range(8):
            px *= 0.9955
            trades.append(TradeRecord(start_ts + i * 0.22, False, px, 7000.0, 7000.0 / px, f"{tid_prefix}-liq-{i}"))
    elif trap_type == "duplicate_packets":
        # Same trade_id repeated 15 times
        for i in range(15):
            trades.append(TradeRecord(start_ts + i * 1.0, True, base_price, 3500.0, 3500.0 / base_price, f"{tid_prefix}-DUP-ID"))
    elif trap_type == "short_unconfirmed_burst":
        # Only 3 prints over 1.5s then silent
        for i in range(3):
            trades.append(TradeRecord(start_ts + i * 0.5, True, base_price, 2500.0, 2500.0 / base_price, f"{tid_prefix}-sb-{i}"))
    return trades


async def run_synthetic_walkforward() -> None:
    print("=== WALK-FORWARD BENCHMARK (SYNTHETIC GROUND TRUTH + FP TRAPS) ===")
    rng = random.Random(42)
    base_ts = 1_760_000_000.0
    total_sim_sec = 3600.0  # 1 hour per stream

    scenarios = [
        ("Binance", "SPOT", "TESTALGO1USDT", 15_000_000.0, 0.55, 450.0, 0.04, "high_liq_low_vol"),
        ("Gate", "FUTURES", "TESTALGO2USDT", 3_500_000.0, 0.35, 300.0, 0.09, "mid_liq_mid_vol"),
        ("Bitget", "SPOT", "TESTALGO3USDT", 800_000.0, 0.22, 180.0, 0.14, "low_liq_high_vol"),
        ("KuCoin", "FUTURES", "TESTALGO4USDT", 2_000_000.0, 0.30, 260.0, 0.08, "mid_liq_mid_vol"),
    ]

    detected_events: List[Tuple[RobotEvent, float]] = []

    async def on_ev(ev: RobotEvent) -> None:
        pass

    engine = RobotEngine(on_robot=on_ev, shadow_mode=True, shadow_log_path=os.devnull)
    all_stream_trades: List[Tuple[str, str, str, float, TradeRecord]] = []
    ground_truth: Dict[Tuple[str, str, str], List[GroundTruthWindow]] = defaultdict(list)

    patterns = ["identical_prints", "variable_size_flow", "repeating_bursts", "passive_absorption", "combined"]
    traps = ["isolated_whale", "liquidation_cascade", "duplicate_packets", "short_unconfirmed_burst"]

    for s_idx, (ex, mk, sym, vol24, rate_hz, mean_usd, vol_pct, regime) in enumerate(scenarios):
        bg = _generate_background_trades(base_ts, total_sim_sec, 1.0, rate_hz, mean_usd, vol_pct, rng)
        injected: List[TradeRecord] = list(bg)

        # Inject 5 true algorithmic regimes (after 180s warmup), spaced 550s apart
        for p_idx, pat in enumerate(patterns):
            t0 = base_ts + 220.0 + p_idx * 620.0
            dur = 55.0
            side = "BUYER" if (p_idx + s_idx) % 2 == 0 else "SELLER"
            injected.extend(_inject_algo_regime(t0, dur, 1.0, side, pat, rng, f"s{s_idx}-p{p_idx}"))
            ground_truth[(ex, mk, sym)].append(GroundTruthWindow(t0, t0 + dur, side, pat, regime))

        # Inject 4 false-positive traps between true regimes
        for t_idx, trap in enumerate(traps):
            t0 = base_ts + 460.0 + t_idx * 620.0
            injected.extend(_inject_fp_trap(t0, 1.0, trap, f"s{s_idx}-t{t_idx}"))

        for tr in injected:
            all_stream_trades.append((ex, mk, sym, vol24, tr))

    # Chronological replay across all independent streams simultaneously
    all_stream_trades.sort(key=lambda x: x[4].ts)

    for ex, mk, sym, vol24, tr in all_stream_trades:
        ev = await engine.process_trade(
            exchange=ex,
            symbol=sym,
            is_buy=tr.is_buy,
            price=tr.price,
            qty_usd=tr.qty_usd,
            ts_sec=tr.ts,
            volume_24h_usd=vol24,
            qty_base=tr.qty_base,
            market_type=mk,
            trade_id=tr.trade_id,
            now_override=tr.ts,
        )
        if ev is not None and ev.event_status == "CONFIRMED":
            detected_events.append((ev, tr.ts))

    # Score detections against ground truth
    matched_gt: set = set()
    tp = 0
    fp = 0
    latencies: List[float] = []
    by_ex: Dict[str, Dict[str, int]] = defaultdict(lambda: {"tp": 0, "fp": 0, "fn": 0})
    by_mk: Dict[str, Dict[str, int]] = defaultdict(lambda: {"tp": 0, "fp": 0, "fn": 0})
    by_pat: Dict[str, Dict[str, int]] = defaultdict(lambda: {"tp": 0, "fn": 0})
    conf_bins: Dict[str, List[int]] = defaultdict(list)

    for ev, det_ts in detected_events:
        key = (ev.exchange, ev.market_type, ev.symbol)
        ev_dir = "BUYER" if ev.side == RobotSide.BUY else "SELLER"
        hit = False
        for g_idx, gw in enumerate(ground_truth.get(key, [])):
            if (key, g_idx) in matched_gt:
                continue
            if gw.side == ev_dir and (gw.start_ts - 5.0) <= det_ts <= (gw.end_ts + 20.0):
                matched_gt.add((key, g_idx))
                hit = True
                tp += 1
                latencies.append(max(0.0, det_ts - gw.start_ts))
                by_ex[ev.exchange]["tp"] += 1
                by_mk[ev.market_type]["tp"] += 1
                by_pat[gw.pattern]["tp"] += 1
                break
        if not hit:
            fp += 1
            by_ex[ev.exchange]["fp"] += 1
            by_mk[ev.market_type]["fp"] += 1

        c_bucket = f"{int(ev.confidence * 10) * 10}-{int(ev.confidence * 10) * 10 + 10}%"
        conf_bins[c_bucket].append(1 if hit else 0)

    total_gt = sum(len(v) for v in ground_truth.values())
    fn = total_gt - len(matched_gt)
    for key, gws in ground_truth.items():
        for g_idx, gw in enumerate(gws):
            if (key, g_idx) not in matched_gt:
                by_ex[key[0]]["fn"] += 1
                by_mk[key[1]]["fn"] += 1
                by_pat[gw.pattern]["fn"] += 1

    precision = tp / max(tp + fp, 1)
    recall = tp / max(total_gt, 1)
    fpr = fp / max(len(scenarios) * len(traps), 1)
    alerts_per_hour = (tp + fp) / (total_sim_sec / 3600.0)
    med_lat = statistics.median(latencies) if latencies else 0.0

    print(f"Total Ground-Truth Activations : {total_gt}")
    print(f"True Positives (TP)            : {tp}")
    print(f"False Positives (FP)           : {fp}")
    print(f"Missed Activations (FN)        : {fn}")
    print(f"Precision                      : {precision * 100:.1f}%")
    print(f"Recall                         : {recall * 100:.1f}%")
    print(f"Trap False-Positive Rate       : {fpr * 100:.1f}%")
    print(f"Median Detection Latency       : {med_lat:.1f}s")
    print(f"Alerts / Hour (all streams)    : {alerts_per_hour:.2f}")
    print("\nBy Pattern:")
    for pat, st in by_pat.items():
        print(f"  {pat:22s}: TP={st['tp']}  Missed={st['fn']}")
    print("\nBy Exchange:")
    for ex, st in by_ex.items():
        print(f"  {ex:10s}: TP={st['tp']}  FP={st['fp']}  Missed={st['fn']}")
    print("\nBy Market Type:")
    for mk, st in by_mk.items():
        print(f"  {mk:10s}: TP={st['tp']}  FP={st['fp']}  Missed={st['fn']}")
    print("\nConfidence Calibration (Predicted Bucket -> Empirical Precision):")
    for cb, outcomes in sorted(conf_bins.items()):
        print(f"  {cb:10s}: n={len(outcomes):2d}  empirical_precision={sum(outcomes)/len(outcomes)*100:.1f}%")


# ==================== 2. REAL HISTORICAL PUBLIC TRADE REPLAY ====================

async def _fetch_binance_spot_trades(session: aiohttp.ClientSession, symbol: str, limit: int = 1000) -> List[TradeRecord]:
    url = f"https://api.binance.com/api/v3/aggTrades?symbol={symbol}&limit={limit}"
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=12)) as resp:
        if resp.status != 200:
            return []
        data = await resp.json()
    out: List[TradeRecord] = []
    for d in data if isinstance(data, list) else []:
        px = float(d["p"])
        q = float(d["q"])
        out.append(TradeRecord(float(d["T"]) / 1000.0, not bool(d["m"]), px, px * q, q, str(d["a"])))
    return out


async def _fetch_bybit_spot_trades(session: aiohttp.ClientSession, symbol: str, limit: int = 1000) -> List[TradeRecord]:
    url = f"https://api.bybit.com/v5/market/recent-trade?category=spot&symbol={symbol}&limit={min(limit, 60)}"
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=12)) as resp:
        if resp.status != 200:
            return []
        data = await resp.json()
    out: List[TradeRecord] = []
    for d in (data.get("result") or {}).get("list") or []:
        px = float(d["price"])
        q = float(d["size"])
        out.append(TradeRecord(float(d["time"]) / 1000.0, str(d["side"]).lower() == "buy", px, px * q, q, str(d["execId"])))
    out.sort(key=lambda x: x.ts)
    return out


async def _fetch_gate_trades(session: aiohttp.ClientSession, symbol: str, market_type: str, limit: int = 1000) -> List[TradeRecord]:
    pair = symbol.replace("USDT", "_USDT")
    if market_type == "SPOT":
        url = f"https://api.gateio.ws/api/v4/spot/trades?currency_pair={pair}&limit={min(limit, 1000)}"
    else:
        url = f"https://api.gateio.ws/api/v4/futures/usdt/trades?contract={pair}&limit={min(limit, 1000)}"
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=12)) as resp:
        if resp.status != 200:
            return []
        data = await resp.json()
    out: List[TradeRecord] = []
    for d in data if isinstance(data, list) else []:
        px = float(d["price"])
        if market_type == "SPOT":
            q = float(d["amount"])
            is_buy = str(d.get("side") or "").lower() == "buy"
            ts = float(d.get("create_time_ms") or float(d.get("create_time") or 0) * 1000.0) / 1000.0
        else:
            sz = float(d["size"])
            q = abs(sz)
            is_buy = sz > 0
            ts = float(d.get("create_time_ms") or float(d.get("create_time") or 0) * 1000.0) / 1000.0
        if px > 0 and q > 0:
            out.append(TradeRecord(ts, is_buy, px, px * q, q, str(d.get("id") or "")))
    out.sort(key=lambda x: x.ts)
    return out


async def run_historical_fetch_replay(pairs_per_feed: int = 2) -> None:
    print("=== REAL HISTORICAL MARKET DATA WALK-FORWARD REPLAY ===")
    async def _noop(ev: RobotEvent) -> None:
        pass

    engine = RobotEngine(on_robot=_noop, shadow_mode=True, shadow_log_path=os.devnull)
    targets = [
        ("Binance", "SPOT", "ARKMUSDT"),
        ("Binance", "SPOT", "WOOUSDT"),
        ("Gate", "SPOT", "ARKMUSDT"),
        ("Gate", "FUTURES", "ARKMUSDT"),
        ("Bybit", "SPOT", "ARKMUSDT"),
    ][: max(1, pairs_per_feed * 2)]

    async with aiohttp.ClientSession() as session:
        total_trades = 0
        confirmed: List[RobotEvent] = []
        for ex, mk, sym in targets:
            if ex == "Binance":
                trades = await _fetch_binance_spot_trades(session, sym)
            elif ex == "Bybit":
                trades = await _fetch_bybit_spot_trades(session, sym)
            else:
                trades = await _fetch_gate_trades(session, sym, mk)

            if not trades:
                print(f"[{ex} {mk} {sym}] No historical trades returned.")
                continue

            span_min = (trades[-1].ts - trades[0].ts) / 60.0
            total_trades += len(trades)
            stream_hits = 0
            for tr in trades:
                ev = await engine.process_trade(
                    exchange=ex,
                    symbol=sym,
                    is_buy=tr.is_buy,
                    price=tr.price,
                    qty_usd=tr.qty_usd,
                    ts_sec=tr.ts,
                    volume_24h_usd=5_000_000.0,
                    qty_base=tr.qty_base,
                    market_type=mk,
                    trade_id=tr.trade_id,
                    now_override=tr.ts,
                )
                if ev is not None and ev.event_status == "CONFIRMED":
                    confirmed.append(ev)
                    stream_hits += 1
            print(f"[{ex:7s} {mk:7s} {sym:10s}] trades={len(trades):4d} span={span_min:5.1f}m -> confirmed={stream_hits}")

        print(f"\nReplay complete: {total_trades} trades processed, {len(confirmed)} confirmed events.")
        for ev in confirmed[:10]:
            print(
                f"  {ev.event_id} | {ev.exchange} {ev.market_type} {ev.symbol} | "
                f"{ev.side.value} | ${ev.total_usd:,.0f} | Score={ev.statistical_anomaly_score} | "
                f"q={ev.fdr_q_value} | Conf={ev.confidence*100:.1f}% | {ev.absorption_status}"
            )


# ==================== 3. SHADOW MODE LOG EVALUATOR ====================

def evaluate_shadow_log(path: str) -> None:
    print(f"=== SHADOW MODE LOG EVALUATION: {path} ===")
    if not os.path.isfile(path):
        print("Shadow log file not found yet. Run the bot with ROBOT_SHADOW_MODE=1 first.")
        return

    rows: List[Dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                continue

    if not rows:
        print("Shadow log is empty.")
        return

    confirmed = [r for r in rows if r.get("event_status") == "CONFIRMED"]
    accel = [r for r in rows if r.get("event_status") == "ACCELERATING"]
    terminated = [r for r in rows if r.get("event_status") == "TERMINATED"]

    t_min = min(float(r.get("logged_at_ts") or 0) for r in rows)
    t_max = max(float(r.get("logged_at_ts") or 0) for r in rows)
    hours = max((t_max - t_min) / 3600.0, 1.0 / 60.0)

    print(f"Observation Span       : {hours:.2f} hours")
    print(f"Confirmed Events       : {len(confirmed)} ({len(confirmed)/hours:.2f} alerts/hour)")
    print(f"Acceleration Updates   : {len(accel)}")
    print(f"Terminated Events      : {len(terminated)}")

    by_ex: Dict[str, int] = defaultdict(int)
    by_mk: Dict[str, int] = defaultdict(int)
    by_abs: Dict[str, int] = defaultdict(int)
    scores: List[float] = []
    confs: List[float] = []

    for r in confirmed:
        by_ex[str(r.get("exchange"))] += 1
        by_mk[str(r.get("market_type"))] += 1
        by_abs[str(r.get("absorption_status"))] += 1
        scores.append(float(r.get("statistical_anomaly_score") or 0.0))
        confs.append(float(r.get("confidence") or 0.0))

    if scores:
        print(f"Median Anomaly Score   : {statistics.median(scores):.2f} (min={min(scores):.2f}, max={max(scores):.2f})")
        print(f"Median Confidence      : {statistics.median(confs)*100:.1f}%")
    print("\nBy Exchange:")
    for k, v in sorted(by_ex.items(), key=lambda x: x[1], reverse=True):
        print(f"  {k:10s}: {v}")
    print("\nBy Market Type:")
    for k, v in sorted(by_mk.items(), key=lambda x: x[1], reverse=True):
        print(f"  {k:10s}: {v}")
    print("\nBy Absorption Status:")
    for k, v in sorted(by_abs.items(), key=lambda x: x[1], reverse=True):
        print(f"  {k}: {v}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Algorithmic Buyer & Seller Detection Engine")
    parser.add_argument("--synthetic", action="store_true", help="Run controlled walk-forward benchmark with FP traps")
    parser.add_argument("--fetch", action="store_true", help="Fetch and replay real historical trades from public APIs")
    parser.add_argument("--pairs-per-feed", type=int, default=2, help="Pairs per feed for --fetch mode")
    parser.add_argument("--shadow", type=str, default="", help="Path to shadow_detections.jsonl to evaluate")
    args = parser.parse_args()

    if args.shadow:
        evaluate_shadow_log(args.shadow)
        return
    if args.fetch:
        asyncio.run(run_historical_fetch_replay(args.pairs_per_feed))
        return
    asyncio.run(run_synthetic_walkforward())


if __name__ == "__main__":
    main()
