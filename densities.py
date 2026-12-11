"""
Независимый модуль скринера плотностей (крупных лимитных стенок) в стакане
для 7 бирж (Binance, Bybit, OKX, Bitget, Gate, KuCoin, Aster) — Фьючерсы и Спот.

Особенности:
- Индивидуальные пороги ($) под КАЖДУЮ биржу и КАЖДЫЙ рынок (Futures / Spot):
    * Binance / Bybit / OKX: Фьючерсы от $900K, Спот от $500K
    * Bitget / Gate / KuCoin / Aster: Фьючерсы и Спот от $300K
- Проверка «нормальности» плотности: минимальное время жизни в стакане (защита от спуфинга),
  аномальность к медиане стакана (min_ratio) и максимальная дистанция от текущей цены.
- Повторное напоминание раз в 2 часа (настраивается), если плотность так и не убрали.
"""

import asyncio
import json
import logging
import statistics
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import aiohttp

from robots import is_robot_blacklisted_symbol
from upticks import extract_base_asset

logger = logging.getLogger("uptick_bot.densities")

# Строгий список стейблкоинов и фиатных тикеров (всегда заблокированы в плотностях)
STABLECOINS_STRICT: Set[str] = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDE", "USDS", "PYUSD",
    "EURC", "EURT", "EURI", "AEUR", "USD1", "RLUSD", "USDD", "USDP", "GUSD",
    "FRAX", "LUSD", "CRVUSD", "XUSD", "USDF", "USTC", "USDG", "USDY", "SUSDE",
    "USD0", "USR", "USDB", "AUSD", "EURS", "EURQ", "USDQ", "PAX", "HUSD",
    "SUSD", "MUSD", "DUSD", "ALUSD", "MIM", "UST", "CUSD", "CEUR", "BFUSD",
    "LDUSDT", "EURA", "TRYB", "IDRT", "BIDR", "BRLA", "MXNT", "ZUSD", "ZEUR",
    "EUR", "GBP", "TRY", "JPY", "AUD", "CHF", "CAD", "USD", "NZD", "CNH",
    "CNY", "HKD", "SGD", "KRW", "MXN", "ZAR", "BRL", "UAH", "RUB", "PLN",
}


def is_stablecoin_symbol(symbol: str) -> bool:
    """Гарантированно отсекает любые стейблкоины и фиатные пары."""
    base = extract_base_asset(symbol)
    if not base:
        return True
    clean = base.replace(".", "")
    if base in STABLECOINS_STRICT or clean in STABLECOINS_STRICT:
        return True
    if clean.endswith("USD") or clean.startswith("USD") or clean.endswith("EUR"):
        if len(clean) <= 6:
            return True
    return False


def is_density_symbol_blocked(symbol: str, exchange: str = "", cfg: Optional[Dict[str, Any]] = None) -> bool:
    """
    Блокирует стейблкоины всегда. Тяжёлые монеты / TradFi (акции, металлы, нефть) блокируются,
    кроме случаев, когда пользователь явно добавил индивидуальную настройку для этой монеты.
    """
    if is_stablecoin_symbol(symbol):
        return True
    if cfg and isinstance(cfg.get("coin_overrides"), dict):
        base = extract_base_asset(symbol)
        if base and base in cfg["coin_overrides"]:
            return False
    return is_robot_blacklisted_symbol(symbol, exchange)

ALL_DENSITY_EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "Gate", "KuCoin", "Aster"]
DEFAULT_MIN_DENSITY_USD = 300_000.0

DEFAULT_EXCHANGE_THRESHOLDS: Dict[str, Dict[str, float]] = {
    "Binance": {"futures": 900_000.0, "spot": 500_000.0},
    "Bybit": {"futures": 900_000.0, "spot": 500_000.0},
    "OKX": {"futures": 900_000.0, "spot": 500_000.0},
    "Bitget": {"futures": 300_000.0, "spot": 300_000.0},
    "Gate": {"futures": 300_000.0, "spot": 300_000.0},
    "KuCoin": {"futures": 300_000.0, "spot": 300_000.0},
    "Aster": {"futures": 300_000.0, "spot": 300_000.0},
}

DEFAULT_DENSITY_CONFIG: Dict[str, Any] = {
    "min_wall_usd": 300_000.0,
    "max_dist_pct": 10.0,      # Дистанция до 10% вверх (ASK/шорт) и вниз (BID/лонг)
    "min_age_sec": 300.0,      # 5 минут в стакане — только реальные плотности (не спуфинг)
    "min_ratio": 5.0,
    "min_vol24h": 500_000.0,
    "repeat_hours": 3.0,       # Строгий антиспам: максимум 1 алерт по одной монете раз в 3 часа
    "cooldown_sec": 300.0,     # Мин. пауза между новыми стенками по той же монете/стороне
    "side_mode": "BOTH",       # BOTH | BID | ASK
    "enable_futures": True,
    "enable_spot": True,
    "exchanges": list(ALL_DENSITY_EXCHANGES),
    "thresholds": {ex: dict(v) for ex, v in DEFAULT_EXCHANGE_THRESHOLDS.items()},
    "coin_overrides": {},      # {"WIF": {"min_wall_usd": 500000, "max_dist_pct": 5.0, "min_age_sec": 60}}
}


class DensitySide(str, Enum):
    BID = "BID"  # Поддержка (покупка / лонг)
    ASK = "ASK"  # Сопротивление (продажа / шорт)


@dataclass
class DensityEvent:
    exchange: str
    symbol: str
    side: DensitySide
    wall_price: float
    current_price: float
    dist_pct: float
    wall_usd: float
    ratio: float
    age_sec: float
    volume_24h_usd: float
    timestamp_utc: str
    market: str = "Futures"    # Futures | Spot
    is_repeat: bool = False


DEFAULT_ZAVAL_EXCHANGES = ["Aster", "Bitget", "KuCoin"]

DEFAULT_ZAVAL_CONFIG: Dict[str, Any] = {
    "min_total_usd": 500_000.0,   # Мин. суммарный объём завала в зоне ($)
    "max_dist_pct": 10.0,         # Зона подсчёта завала от текущей цены (%)
    "min_imbalance": 4.0,         # Мин. перекос сторон (заваленная / противоположная >= 4× — отсекает обычную ликвидность)
    "min_vol_share_pct": 2.0,     # Мин. доля завала от 24ч оборота монеты (%) — отсекает просто ликвидные монеты
    "min_levels": 4,              # Мин. кол-во жирных уровней подряд (именно пачка плотностей, а не 1 заявка)
    "min_age_sec": 300.0,         # 5 минут плотности не убираются -> подтверждённый завал
    "repeat_hours": 3.0,          # 1 алерт по монете раз в 3 часа
    "side_mode": "BOTH",          # BOTH | BID | ASK
    "exchanges": list(DEFAULT_ZAVAL_EXCHANGES),
}


@dataclass
class ZavalEvent:
    exchange: str
    market: str
    symbol: str
    side: DensitySide             # BID (завал снизу -> отскок в LONG) | ASK (завал сверху -> отскок в SHORT)
    total_usd: float              # Суммарный объём завала в зоне ($)
    opp_total_usd: float          # Объём противоположной стороны в той же зоне ($)
    imbalance: float              # Перекос сторон (total_usd / opp_total_usd)
    levels_count: int             # Сколько крупных плотностей наставлено
    min_dist_pct: float           # Ближайшая граница завала от текущей цены (%)
    max_dist_pct: float           # Дальняя граница завала от текущей цены (%)
    current_price: float
    vol_share_pct: float          # Доля завала от 24ч оборота монеты (%)
    age_sec: float                # Сколько секунд завал держится без снятия
    volume_24h_usd: float
    timestamp_utc: str


def normalize_zaval_config(raw: Any) -> Dict[str, Any]:
    """Нормализует пользовательские настройки детектора Завала стакана."""
    cfg = dict(DEFAULT_ZAVAL_CONFIG)
    data: Dict[str, Any] = {}
    if isinstance(raw, dict):
        data = raw
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                data = parsed
        except Exception:
            data = {}

    cfg["min_total_usd"] = round(max(50_000.0, _safe_float(data.get("min_total_usd"), cfg["min_total_usd"])), 2)
    cfg["max_dist_pct"] = round(min(25.0, max(0.5, _safe_float(data.get("max_dist_pct"), cfg["max_dist_pct"]))), 2)
    cfg["min_imbalance"] = round(min(50.0, max(2.0, _safe_float(data.get("min_imbalance"), cfg["min_imbalance"]))), 1)
    cfg["min_vol_share_pct"] = round(min(100.0, max(0.0, _safe_float(data.get("min_vol_share_pct"), cfg["min_vol_share_pct"]))), 2)
    cfg["min_levels"] = max(2, min(30, int(_safe_float(data.get("min_levels"), cfg["min_levels"]))))
    cfg["min_age_sec"] = round(min(3600.0, max(0.0, _safe_float(data.get("min_age_sec"), cfg["min_age_sec"]))), 1)
    cfg["repeat_hours"] = round(min(24.0, max(0.25, _safe_float(data.get("repeat_hours"), cfg["repeat_hours"]))), 2)
    side_mode = str(data.get("side_mode") or cfg["side_mode"]).strip().upper()
    cfg["side_mode"] = side_mode if side_mode in ("BOTH", "BID", "ASK") else "BOTH"
    raw_ex = data.get("exchanges")
    if isinstance(raw_ex, list):
        valid_ex = [str(e) for e in raw_ex if str(e) in ALL_DENSITY_EXCHANGES]
        cfg["exchanges"] = valid_ex if valid_ex else list(DEFAULT_ZAVAL_EXCHANGES)
    else:
        cfg["exchanges"] = list(DEFAULT_ZAVAL_EXCHANGES)
    return cfg


def zaval_matches_user_config(
    side: str,
    total_usd: float,
    imbalance: float,
    vol_share_pct: float,
    levels_count: int,
    age_sec: float,
    cfg: Dict[str, Any],
    exchange: str = "",
) -> bool:
    if exchange and exchange not in cfg.get("exchanges", DEFAULT_ZAVAL_EXCHANGES):
        return False
    side_mode = cfg.get("side_mode", "BOTH")
    if side_mode == "BID" and side != "BID":
        return False
    if side_mode == "ASK" and side != "ASK":
        return False
    if total_usd < float(cfg.get("min_total_usd", 500_000.0)):
        return False
    if imbalance < float(cfg.get("min_imbalance", 4.0)):
        return False
    if vol_share_pct < float(cfg.get("min_vol_share_pct", 2.0)):
        return False
    if levels_count < int(cfg.get("min_levels", 4)):
        return False
    if age_sec < float(cfg.get("min_age_sec", 300.0)):
        return False
    return True


class ZavalEngine:
    """
    Детектор «Завала стакана» (пачка плотностей с одной стороны):
    - Сравнивает суммарный объём BID и ASK в зоне max_dist_pct (напр. 10%).
    - Если обе стороны примерно равны (обычная ликвидность) -> пропускает.
    - Проверяет долю завала к 24ч обороту монеты и количество жирных уровней.
    - Ждёт min_age_sec (5 мин), чтобы убедиться, что плотности реально не убирают.
    """

    def __init__(self, on_zaval: Callable[[ZavalEvent], Any]) -> None:
        self.on_zaval = on_zaval
        self.enabled: bool = True
        self.config: Dict[str, Any] = dict(DEFAULT_ZAVAL_CONFIG)
        # (exchange, market, symbol, side) -> (first_seen_ts, last_seen_ts, peak_usd)
        self._tracked: Dict[Tuple[str, str, str, DensitySide], Tuple[float, float, float]] = {}
        # base_coin -> last_alert_ts (строгий антиспам раз в repeat_hours)
        self._coin_last_alert: Dict[str, float] = {}

    def update_config(self, cfg: Dict[str, Any], enabled: Optional[bool] = None) -> None:
        self.config = normalize_zaval_config(cfg)
        if enabled is not None:
            self.enabled = bool(enabled)

    async def process_orderbook(
        self,
        exchange: str,
        market: str,
        symbol: str,
        bids: List[Any],
        asks: List[Any],
        volume_24h_usd: float,
        ct_val: float = 1.0,
    ) -> None:
        if not self.enabled or not bids or not asks or volume_24h_usd <= 0:
            return
        if exchange not in self.config.get("exchanges", DEFAULT_ZAVAL_EXCHANGES):
            return
        if is_density_symbol_blocked(symbol, exchange, None):
            return

        def _extract(lvl: Any) -> Tuple[float, float]:
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                return _safe_float(lvl[0]), _safe_float(lvl[1])
            if isinstance(lvl, dict):
                return _safe_float(lvl.get("p") or lvl.get("price")), _safe_float(lvl.get("s") or lvl.get("size"))
            return 0.0, 0.0

        best_bid, _ = _extract(bids[0])
        best_ask, _ = _extract(asks[0])
        if best_bid <= 0 or best_ask <= 0 or best_bid > best_ask:
            return
        mid = (best_bid + best_ask) / 2.0

        cfg = self.config
        max_dist = float(cfg["max_dist_pct"])
        min_total = float(cfg["min_total_usd"])
        min_imb = float(cfg["min_imbalance"])
        min_vol_share = float(cfg["min_vol_share_pct"])
        min_lvls = int(cfg["min_levels"])
        min_age = float(cfg["min_age_sec"])
        repeat_sec = float(cfg["repeat_hours"]) * 3600.0
        side_mode = str(cfg["side_mode"])
        now = time.time()

        def _zone_levels(levels: List[Any]) -> List[Tuple[float, float]]:
            out: List[Tuple[float, float]] = []
            for lvl in levels[:100]:
                px, qty = _extract(lvl)
                if px <= 0 or qty <= 0:
                    continue
                dist = abs(px - mid) / mid * 100.0
                if dist <= max_dist:
                    out.append((dist, px * qty * ct_val))
            return out

        bid_lvls = _zone_levels(bids)
        ask_lvls = _zone_levels(asks)
        if not bid_lvls or not ask_lvls:
            return

        bid_total = sum(x[1] for x in bid_lvls)
        ask_total = sum(x[1] for x in ask_lvls)

        for side, my_lvls, my_total, opp_total in (
            (DensitySide.BID, bid_lvls, bid_total, ask_total),
            (DensitySide.ASK, ask_lvls, ask_total, bid_total),
        ):
            tkey = (exchange, market, symbol, side)
            if side_mode != "BOTH" and side.value != side_mode:
                self._tracked.pop(tkey, None)
                continue

            imbalance = my_total / max(opp_total, 1.0)
            vol_share = (my_total / volume_24h_usd) * 100.0

            # Считаем именно жирные уровни (каждый >= 2× медианы противоположной стороны и >= $15K)
            opp_med = max(1_000.0, statistics.median(x[1] for x in (ask_lvls if side == DensitySide.BID else bid_lvls)))
            heavy_thr = max(15_000.0, opp_med * 2.5, min_total * 0.04)
            heavy_lvls = [x for x in my_lvls if x[1] >= heavy_thr]

            # Защита от 1 одиночной заявки (если 1 уровень > 70% всей суммы — это одиночная плотность, не завал)
            max_single = max((x[1] for x in my_lvls), default=0.0)
            is_cluster = len(heavy_lvls) >= min_lvls and (max_single / max(my_total, 1.0)) <= 0.70

            is_valid = (
                my_total >= min_total
                and imbalance >= min_imb
                and vol_share >= min_vol_share
                and is_cluster
            )

            if not is_valid:
                # Если завал убрали или он ослаб — сбрасываем таймер удержания
                prev = self._tracked.get(tkey)
                if prev is not None and (now - prev[1]) > 45.0:
                    self._tracked.pop(tkey, None)
                continue

            prev = self._tracked.get(tkey)
            # Если объём завала упал более чем на 35% от пика или пропадал > 45с — плотности убирали, сбрасываем таймер
            if prev is None or (now - prev[1]) > 45.0 or my_total < prev[2] * 0.65:
                first_ts = now
                peak_usd = my_total
            else:
                first_ts = prev[0]
                peak_usd = max(prev[2], my_total)

            self._tracked[tkey] = (first_ts, now, peak_usd)
            age_sec = now - first_ts

            if age_sec >= min_age:
                base_coin = extract_base_asset(symbol) or symbol
                if (now - self._coin_last_alert.get(base_coin, 0.0)) >= repeat_sec:
                    self._coin_last_alert[base_coin] = now
                    dists = [x[0] for x in heavy_lvls]
                    ev = ZavalEvent(
                        exchange=exchange,
                        market=market,
                        symbol=symbol,
                        side=side,
                        total_usd=round(my_total, 2),
                        opp_total_usd=round(opp_total, 2),
                        imbalance=round(imbalance, 1),
                        levels_count=len(heavy_lvls),
                        min_dist_pct=round(min(dists), 2),
                        max_dist_pct=round(max(dists), 2),
                        current_price=mid,
                        vol_share_pct=round(vol_share, 1),
                        age_sec=round(age_sec, 1),
                        volume_24h_usd=volume_24h_usd,
                        timestamp_utc=datetime.now(timezone.utc).strftime("%H:%M:%S"),
                    )
                    await self.on_zaval(ev)


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def format_duration_ru(sec: float) -> str:
    s = max(0, int(round(sec)))
    if s >= 3600:
        h = s // 3600
        m = (s % 3600) // 60
        return f"{h}ч {m}м" if m > 0 else f"{h}ч"
    if s >= 60:
        m = s // 60
        rem = s % 60
        return f"{m}м {rem}с" if rem > 0 else f"{m}м"
    return f"{s}с"


def get_threshold_for_exchange(cfg: Dict[str, Any], exchange: str, market: str) -> float:
    """Возвращает мин. размер плотности ($) для конкретной биржи и рынка ('Futures' или 'Spot')."""
    mk = "spot" if str(market).lower() == "spot" else "futures"
    th_map = cfg.get("thresholds")
    if isinstance(th_map, dict) and exchange in th_map and isinstance(th_map[exchange], dict):
        val = _safe_float(th_map[exchange].get(mk), 0.0)
        if val > 0:
            return val
    default_ex = DEFAULT_EXCHANGE_THRESHOLDS.get(exchange, {"futures": 300_000.0, "spot": 300_000.0})
    return float(default_ex.get(mk, DEFAULT_MIN_DENSITY_USD))


def get_coin_density_params(
    cfg: Dict[str, Any], exchange: str, market: str, symbol: str
) -> Tuple[float, float, float]:
    """
    Возвращает (min_wall_usd, max_dist_pct, min_age_sec) для конкретной монеты:
    если для монеты задана индивидуальная настройка в coin_overrides — применяет её,
    иначе использует порог биржи + общие параметры.
    """
    min_wall = get_threshold_for_exchange(cfg, exchange, market)
    max_dist = float(cfg.get("max_dist_pct", 10.0))
    min_age = float(cfg.get("min_age_sec", 300.0))
    overrides = cfg.get("coin_overrides")
    if isinstance(overrides, dict) and overrides:
        base = extract_base_asset(symbol)
        ov = overrides.get(base)
        if isinstance(ov, dict):
            if _safe_float(ov.get("min_wall_usd"), 0.0) > 0:
                min_wall = _safe_float(ov.get("min_wall_usd"), min_wall)
            if _safe_float(ov.get("max_dist_pct"), 0.0) > 0:
                max_dist = _safe_float(ov.get("max_dist_pct"), max_dist)
            if ov.get("min_age_sec") is not None and ov.get("min_age_sec") != "":
                min_age = max(0.0, _safe_float(ov.get("min_age_sec"), min_age))
    return min_wall, max_dist, min_age


def normalize_density_config(raw: Any) -> Dict[str, Any]:
    """Нормализует пользовательские настройки скринера плотностей (включая пороги по биржам и монетам)."""
    cfg: Dict[str, Any] = {
        k: (dict(v) if isinstance(v, dict) else list(v) if isinstance(v, list) else v)
        for k, v in DEFAULT_DENSITY_CONFIG.items()
    }
    cfg["thresholds"] = {ex: dict(v) for ex, v in DEFAULT_EXCHANGE_THRESHOLDS.items()}
    cfg["coin_overrides"] = {}

    data: Dict[str, Any] = {}
    if isinstance(raw, dict):
        data = raw
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                data = parsed
        except Exception:
            data = {}

    cfg["min_wall_usd"] = round(max(10_000.0, _safe_float(data.get("min_wall_usd"), cfg["min_wall_usd"])), 2)
    cfg["max_dist_pct"] = round(min(25.0, max(0.05, _safe_float(data.get("max_dist_pct"), cfg["max_dist_pct"]))), 2)
    cfg["min_age_sec"] = round(min(3600.0, max(0.0, _safe_float(data.get("min_age_sec"), cfg["min_age_sec"]))), 1)
    cfg["min_ratio"] = round(min(100.0, max(1.5, _safe_float(data.get("min_ratio"), cfg["min_ratio"]))), 1)
    cfg["min_vol24h"] = round(max(0.0, _safe_float(data.get("min_vol24h"), cfg["min_vol24h"])), 2)
    cfg["repeat_hours"] = round(min(24.0, max(0.25, _safe_float(data.get("repeat_hours"), cfg["repeat_hours"]))), 2)
    cfg["cooldown_sec"] = round(min(3600.0, max(30.0, _safe_float(data.get("cooldown_sec"), cfg["cooldown_sec"]))), 1)
    cfg["enable_futures"] = bool(data.get("enable_futures", cfg["enable_futures"]))
    cfg["enable_spot"] = bool(data.get("enable_spot", cfg["enable_spot"]))
    if not cfg["enable_futures"] and not cfg["enable_spot"]:
        cfg["enable_futures"] = True

    side_mode = str(data.get("side_mode") or cfg["side_mode"]).strip().upper()
    cfg["side_mode"] = side_mode if side_mode in ("BOTH", "BID", "ASK") else "BOTH"

    raw_ex = data.get("exchanges")
    if isinstance(raw_ex, list):
        valid_ex = [str(e) for e in raw_ex if str(e) in ALL_DENSITY_EXCHANGES]
        cfg["exchanges"] = valid_ex if valid_ex else list(ALL_DENSITY_EXCHANGES)
    else:
        cfg["exchanges"] = list(ALL_DENSITY_EXCHANGES)

    raw_th = data.get("thresholds")
    if isinstance(raw_th, dict):
        for ex in ALL_DENSITY_EXCHANGES:
            if isinstance(raw_th.get(ex), dict):
                fut_v = _safe_float(raw_th[ex].get("futures"), DEFAULT_EXCHANGE_THRESHOLDS[ex]["futures"])
                spot_v = _safe_float(raw_th[ex].get("spot"), DEFAULT_EXCHANGE_THRESHOLDS[ex]["spot"])
                cfg["thresholds"][ex] = {
                    "futures": round(max(10_000.0, fut_v), 2),
                    "spot": round(max(10_000.0, spot_v), 2),
                }

    raw_ov = data.get("coin_overrides")
    if isinstance(raw_ov, dict):
        clean_ov: Dict[str, Dict[str, float]] = {}
        for k, v in raw_ov.items():
            base = extract_base_asset(str(k))
            if not base or is_stablecoin_symbol(base) or not isinstance(v, dict):
                continue
            ov_wall = round(max(10_000.0, _safe_float(v.get("min_wall_usd"), 300_000.0)), 2)
            ov_dist = round(min(25.0, max(0.05, _safe_float(v.get("max_dist_pct"), cfg["max_dist_pct"]))), 2)
            ov_age = round(min(3600.0, max(0.0, _safe_float(v.get("min_age_sec"), cfg["min_age_sec"]))), 1)
            clean_ov[base] = {
                "min_wall_usd": ov_wall,
                "max_dist_pct": ov_dist,
                "min_age_sec": ov_age,
            }
        cfg["coin_overrides"] = clean_ov

    return cfg


def density_matches_user_config(
    exchange: str,
    side: str,
    wall_usd: float,
    dist_pct: float,
    age_sec: float,
    ratio: float,
    volume_24h_usd: float,
    cfg: Dict[str, Any],
    market: str = "Futures",
    symbol: str = "",
) -> bool:
    """Проверяет, соответствует ли найденная плотность фильтрам пользователя (с учётом биржи, рынка и монеты)."""
    if symbol and is_stablecoin_symbol(symbol):
        return False
    if exchange not in cfg.get("exchanges", ALL_DENSITY_EXCHANGES):
        return False
    is_spot = str(market).lower() == "spot"
    if is_spot and not cfg.get("enable_spot", True):
        return False
    if not is_spot and not cfg.get("enable_futures", True):
        return False
    side_mode = cfg.get("side_mode", "BOTH")
    if side_mode == "BID" and side != "BID":
        return False
    if side_mode == "ASK" and side != "ASK":
        return False
    min_wall, max_dist, min_age = get_coin_density_params(cfg, exchange, market, symbol)
    if wall_usd < min_wall:
        return False
    if dist_pct > max_dist:
        return False
    if age_sec < min_age:
        return False
    if ratio < float(cfg.get("min_ratio", 5.0)):
        return False
    if volume_24h_usd < float(cfg.get("min_vol24h", 500_000.0)):
        return False
    return True


class DensityEngine:
    """
    Движок скринера плотностей (Futures + Spot на 7 биржах):
    - Отслеживает реальное время жизни каждой стенки (защита от спуфинга).
    - Использует порог конкретной биржи и рынка (Futures / Spot).
    - Если плотность не убрали — отправляет повторное напоминание каждые repeat_hours (по умолчанию 2ч).
    """

    def __init__(
        self,
        on_density: Callable[[DensityEvent], Any],
        zaval_engine: Optional[ZavalEngine] = None,
    ) -> None:
        self.on_density = on_density
        self.zaval_engine = zaval_engine
        self.config: Dict[str, Any] = normalize_density_config(None)
        # (exchange, market, symbol, side, price_str) -> (first_seen_ts, last_seen_ts, wall_usd)
        self._tracked: Dict[Tuple[str, str, str, DensitySide, str], Tuple[float, float, float]] = {}
        # (exchange, market, symbol, side, price_str) -> last_alert_ts
        self._wall_last_alert: Dict[Tuple[str, str, str, DensitySide, str], float] = {}
        # base_coin -> last_alert_ts (строгий антиспам: 1 алерт по монете раз в repeat_hours часов)
        self._coin_last_alert: Dict[str, float] = {}
        # (exchange, market, symbol, side) -> (ts, wall_price, current_price, dist_pct, wall_usd, ratio, age_sec, vol24h)
        self._active: Dict[
            Tuple[str, str, str, DensitySide],
            Tuple[float, float, float, float, float, float, float, float],
        ] = {}

    def update_config(self, cfg: Dict[str, Any]) -> None:
        self.config = normalize_density_config(cfg)
        logger.info(
            "[DensityEngine] Конфиг обновлён: дист<=%s%%, жизнь>=%ss, x>=%s, повтор=%sч, фьюч=%s, спот=%s, бирж=%s",
            self.config["max_dist_pct"],
            self.config["min_age_sec"],
            self.config["min_ratio"],
            self.config["repeat_hours"],
            self.config["enable_futures"],
            self.config["enable_spot"],
            len(self.config["exchanges"]),
        )

    async def process_orderbook(
        self,
        exchange: str,
        market: str,
        symbol: str,
        bids: List[Any],
        asks: List[Any],
        volume_24h_usd: float,
        ct_val: float = 1.0,
    ) -> None:
        if not bids or not asks:
            return
        if self.zaval_engine is not None:
            await self.zaval_engine.process_orderbook(
                exchange, market, symbol, bids, asks, volume_24h_usd, ct_val=ct_val
            )
        cfg = self.config
        if is_density_symbol_blocked(symbol, exchange, cfg):
            return
        if exchange not in cfg["exchanges"]:
            return
        is_spot = str(market).lower() == "spot"
        if is_spot and not cfg["enable_spot"]:
            return
        if not is_spot and not cfg["enable_futures"]:
            return
        if volume_24h_usd < float(cfg["min_vol24h"]):
            return

        def _extract_px_qty(lvl: Any) -> Tuple[float, float]:
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                return _safe_float(lvl[0]), _safe_float(lvl[1])
            if isinstance(lvl, dict):
                return _safe_float(lvl.get("p") or lvl.get("price")), _safe_float(lvl.get("s") or lvl.get("size"))
            return 0.0, 0.0

        best_bid, _ = _extract_px_qty(bids[0])
        best_ask, _ = _extract_px_qty(asks[0])
        if best_bid <= 0 or best_ask <= 0 or best_bid > best_ask:
            return
        mid = (best_bid + best_ask) / 2.0

        min_wall, max_dist, min_age = get_coin_density_params(cfg, exchange, market, symbol)
        min_ratio = float(cfg["min_ratio"])
        repeat_sec = float(cfg["repeat_hours"]) * 3600.0
        cd_sec = float(cfg["cooldown_sec"])
        side_mode = str(cfg["side_mode"])
        now = time.time()

        seen_keys: Set[Tuple[str, str, str, DensitySide, str]] = set()

        def _parse_side(levels: List[Any]) -> List[Tuple[float, float, str]]:
            out: List[Tuple[float, float, str]] = []
            for lvl in levels[:100]:
                px, qty = _extract_px_qty(lvl)
                if px > 0 and qty > 0:
                    out.append((px, px * qty * ct_val, f"{px:g}"))
            return out

        parsed_sides: List[Tuple[DensitySide, List[Tuple[float, float, str]]]] = []
        if side_mode in ("BOTH", "BID"):
            parsed_sides.append((DensitySide.BID, _parse_side(bids)))
        if side_mode in ("BOTH", "ASK"):
            parsed_sides.append((DensitySide.ASK, _parse_side(asks)))

        for side, lvls in parsed_sides:
            if len(lvls) < 3:
                continue
            med_usd = max(500.0, statistics.median(x[1] for x in lvls))
            best_cand: Optional[Tuple[float, float, float, float, float, str]] = None

            for px, usd, px_key in lvls:
                dist_pct = abs(px - mid) / mid * 100.0
                if dist_pct > max_dist:
                    continue
                if usd < min_wall:
                    continue
                ratio = usd / med_usd
                if ratio < min_ratio:
                    continue

                tkey = (exchange, market, symbol, side, px_key)
                seen_keys.add(tkey)
                prev = self._tracked.get(tkey)
                # Если стенка пропадала больше чем на 45с — считаем её новой
                if prev is None or (now - prev[1]) > 45.0:
                    first_ts = now
                    self._wall_last_alert.pop(tkey, None)
                else:
                    first_ts = prev[0]
                self._tracked[tkey] = (first_ts, now, usd)
                age_sec = now - first_ts

                if age_sec >= min_age:
                    if best_cand is None or usd > best_cand[2]:
                        best_cand = (px, dist_pct, usd, ratio, age_sec, px_key)

            if best_cand is not None:
                w_px, d_pct, w_usd, rat, age_s, px_key = best_cand
                akey = (exchange, market, symbol, side)
                tkey = (exchange, market, symbol, side, px_key)
                self._active[akey] = (
                    now,
                    w_px,
                    mid,
                    round(d_pct, 2),
                    round(w_usd, 2),
                    round(rat, 1),
                    round(age_s, 1),
                    volume_24h_usd,
                )

                base_coin = extract_base_asset(symbol) or symbol
                last_coin_ts = self._coin_last_alert.get(base_coin, 0.0)
                if (now - last_coin_ts) >= repeat_sec:
                    last_wall_ts = self._wall_last_alert.get(tkey, 0.0)
                    is_repeat = last_wall_ts > 0.0
                    self._coin_last_alert[base_coin] = now
                    self._wall_last_alert[tkey] = now
                    ev = DensityEvent(
                        exchange=exchange,
                        symbol=symbol,
                        side=side,
                        wall_price=w_px,
                        current_price=mid,
                        dist_pct=round(d_pct, 2),
                        wall_usd=round(w_usd, 2),
                        ratio=round(rat, 1),
                        age_sec=round(age_s, 1),
                        volume_24h_usd=volume_24h_usd,
                        timestamp_utc=datetime.now(timezone.utc).strftime("%H:%M:%S"),
                        market=market,
                        is_repeat=is_repeat,
                    )
                    await self.on_density(ev)

        # Чистим убранные стенки по этой паре (если их нет в стакане > 45с)
        stale = [
            k
            for k, v in self._tracked.items()
            if k[0] == exchange and k[1] == market and k[2] == symbol and k not in seen_keys and (now - v[1]) > 45.0
        ]
        for k in stale:
            self._tracked.pop(k, None)
            self._wall_last_alert.pop(k, None)

    def get_active_densities(
        self,
    ) -> List[Tuple[str, str, str, DensitySide, float, float, float, float, float, float, float]]:
        now = time.time()
        expired = [k for k, v in self._active.items() if (now - v[0]) > 60.0]
        for k in expired:
            self._active.pop(k, None)
        out = [
            (ex, mk, sym, side, v[1], v[2], v[3], v[4], v[5], v[6], v[7])
            for (ex, mk, sym, side), v in self._active.items()
        ]
        out.sort(key=lambda x: x[7], reverse=True)
        return out


# ==================== ЛЁГКИЕ СКАНЕРЫ СТАКАНОВ (7 БИРЖ: FUTURES + SPOT) ====================

async def _fetch_json(session: aiohttp.ClientSession, url: str, timeout_sec: float = 5.0) -> Optional[Any]:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout_sec)) as resp:
            if resp.status != 200:
                return None
            return await resp.json()
    except Exception:
        return None


async def _binance_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    while True:
        try:
            if "Binance" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, float]] = []

            if eng.config["enable_futures"]:
                f_tk = await _fetch_json(session, "https://fapi.binance.com/fapi/v1/ticker/24hr", timeout_sec=10.0)
                if isinstance(f_tk, list):
                    fp = [
                        (str(it.get("symbol") or ""), _safe_float(it.get("quoteVolume")))
                        for it in f_tk
                        if str(it.get("symbol") or "").endswith("USDT")
                        and not is_density_symbol_blocked(str(it.get("symbol") or ""), "", eng.config)
                        and _safe_float(it.get("quoteVolume")) >= min_v
                    ]
                    fp.sort(key=lambda x: x[1], reverse=True)
                    tasks_meta.extend(("Futures", s, v) for s, v in fp[:45])

            if eng.config["enable_spot"]:
                s_tk = await _fetch_json(session, "https://api.binance.com/api/v3/ticker/24hr", timeout_sec=10.0)
                if isinstance(s_tk, list):
                    sp = [
                        (str(it.get("symbol") or ""), _safe_float(it.get("quoteVolume")))
                        for it in s_tk
                        if str(it.get("symbol") or "").endswith("USDT")
                        and not is_density_symbol_blocked(str(it.get("symbol") or ""), "", eng.config)
                        and _safe_float(it.get("quoteVolume")) >= min_v
                    ]
                    sp.sort(key=lambda x: x[1], reverse=True)
                    tasks_meta.extend(("Spot", s, v) for s, v in sp[:40])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, sym: str, vol: float) -> None:
                async with sem:
                    url = (
                        f"https://fapi.binance.com/fapi/v1/depth?symbol={sym}&limit=100"
                        if mk == "Futures"
                        else f"https://api.binance.com/api/v3/depth?symbol={sym}&limit=100"
                    )
                    d = await _fetch_json(session, url)
                    if isinstance(d, dict):
                        await eng.process_orderbook("Binance", mk, sym, d.get("bids") or [], d.get("asks") or [], vol)

            for _ in range(18):
                if "Binance" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, s, v) for m, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[Binance Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _bybit_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    while True:
        try:
            if "Bybit" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, float]] = []

            for mk, cat, lim_n in (("Futures", "linear", 45), ("Spot", "spot", 40)):
                if (mk == "Futures" and not eng.config["enable_futures"]) or (mk == "Spot" and not eng.config["enable_spot"]):
                    continue
                tk = await _fetch_json(session, f"https://api.bybit.com/v5/market/tickers?category={cat}", timeout_sec=10.0)
                arr = ((tk or {}).get("result") or {}).get("list") or []
                items = [
                    (str(it.get("symbol") or ""), _safe_float(it.get("turnover24h")))
                    for it in arr
                    if str(it.get("symbol") or "").endswith("USDT")
                    and not is_density_symbol_blocked(str(it.get("symbol") or ""), "", eng.config)
                    and _safe_float(it.get("turnover24h")) >= min_v
                ]
                items.sort(key=lambda x: x[1], reverse=True)
                tasks_meta.extend((mk, s, v) for s, v in items[:lim_n])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, sym: str, vol: float) -> None:
                async with sem:
                    cat = "linear" if mk == "Futures" else "spot"
                    d = await _fetch_json(
                        session,
                        f"https://api.bybit.com/v5/market/orderbook?category={cat}&symbol={sym}&limit=100",
                    )
                    res = (d or {}).get("result") or {}
                    if res:
                        await eng.process_orderbook("Bybit", mk, sym, res.get("b") or [], res.get("a") or [], vol)

            for _ in range(18):
                if "Bybit" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, s, v) for m, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[Bybit Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _okx_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    ct_vals: Dict[str, float] = {}
    while True:
        try:
            if "OKX" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, str, float]] = []

            if eng.config["enable_futures"]:
                inst_data = await _fetch_json(
                    session, "https://www.okx.com/api/v5/public/instruments?instType=SWAP", timeout_sec=10.0
                )
                for it in (inst_data or {}).get("data") or []:
                    iid = str(it.get("instId") or "")
                    if iid.endswith("-USDT-SWAP"):
                        ct_vals[iid] = _safe_float(it.get("ctVal"), 1.0)
                tk = await _fetch_json(session, "https://www.okx.com/api/v5/market/tickers?instType=SWAP", timeout_sec=10.0)
                items = []
                for it in (tk or {}).get("data") or []:
                    iid = str(it.get("instId") or "")
                    if not iid.endswith("-USDT-SWAP") or is_density_symbol_blocked(iid, "OKX", eng.config):
                        continue
                    v = _safe_float(it.get("volCcy24h")) * _safe_float(it.get("last"))
                    if v >= min_v:
                        items.append((iid, v))
                items.sort(key=lambda x: x[1], reverse=True)
                tasks_meta.extend(("Futures", iid, iid.replace("-USDT-SWAP", "USDT"), v) for iid, v in items[:35])

            if eng.config["enable_spot"]:
                tk = await _fetch_json(session, "https://www.okx.com/api/v5/market/tickers?instType=SPOT", timeout_sec=10.0)
                items = []
                for it in (tk or {}).get("data") or []:
                    iid = str(it.get("instId") or "")
                    if not iid.endswith("-USDT") or is_density_symbol_blocked(iid, "OKX", eng.config):
                        continue
                    v = _safe_float(it.get("volCcy24h"))
                    if v >= min_v:
                        items.append((iid, v))
                items.sort(key=lambda x: x[1], reverse=True)
                tasks_meta.extend(("Spot", iid, iid.replace("-USDT", "USDT"), v) for iid, v in items[:35])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, iid: str, sym: str, vol: float) -> None:
                async with sem:
                    d = await _fetch_json(session, f"https://www.okx.com/api/v5/market/books?instId={iid}&sz=100")
                    arr = (d or {}).get("data") or []
                    if arr:
                        ct = ct_vals.get(iid, 1.0) if mk == "Futures" else 1.0
                        await eng.process_orderbook("OKX", mk, sym, arr[0].get("bids") or [], arr[0].get("asks") or [], vol, ct_val=ct)

            for _ in range(18):
                if "OKX" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, i, s, v) for m, i, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(11.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[OKX Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _bitget_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    while True:
        try:
            if "Bitget" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, float]] = []

            if eng.config["enable_futures"]:
                tk = await _fetch_json(
                    session, "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES", timeout_sec=10.0
                )
                items = [
                    (str(it.get("symbol") or ""), _safe_float(it.get("usdtVolume")))
                    for it in (tk or {}).get("data") or []
                    if str(it.get("symbol") or "").endswith("USDT")
                    and not is_density_symbol_blocked(str(it.get("symbol") or ""), "", eng.config)
                    and _safe_float(it.get("usdtVolume")) >= min_v
                ]
                items.sort(key=lambda x: x[1], reverse=True)
                tasks_meta.extend(("Futures", s, v) for s, v in items[:35])

            if eng.config["enable_spot"]:
                tk = await _fetch_json(session, "https://api.bitget.com/api/v2/spot/market/tickers", timeout_sec=10.0)
                items = [
                    (str(it.get("symbol") or ""), _safe_float(it.get("usdtVolume")))
                    for it in (tk or {}).get("data") or []
                    if str(it.get("symbol") or "").endswith("USDT")
                    and not is_density_symbol_blocked(str(it.get("symbol") or ""), "", eng.config)
                    and _safe_float(it.get("usdtVolume")) >= min_v
                ]
                items.sort(key=lambda x: x[1], reverse=True)
                tasks_meta.extend(("Spot", s, v) for s, v in items[:35])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, sym: str, vol: float) -> None:
                async with sem:
                    url = (
                        f"https://api.bitget.com/api/v2/mix/market/merge-depth?productType=USDT-FUTURES&symbol={sym}&limit=100"
                        if mk == "Futures"
                        else f"https://api.bitget.com/api/v2/spot/market/merge-depth?symbol={sym}&limit=100"
                    )
                    d = await _fetch_json(session, url)
                    res = (d or {}).get("data") or {}
                    if res:
                        await eng.process_orderbook("Bitget", mk, sym, res.get("bids") or [], res.get("asks") or [], vol)

            for _ in range(18):
                if "Bitget" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, s, v) for m, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(11.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[Bitget Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _gate_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    quanto_map: Dict[str, float] = {}
    while True:
        try:
            if "Gate" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, str, float]] = []

            if eng.config["enable_futures"]:
                c_data = await _fetch_json(session, "https://api.gateio.ws/api/v4/futures/usdt/contracts", timeout_sec=10.0)
                if isinstance(c_data, list):
                    for it in c_data:
                        nm = str(it.get("name") or "")
                        if nm:
                            quanto_map[nm] = _safe_float(it.get("quanto_multiplier"), 1.0)
                tk = await _fetch_json(session, "https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout_sec=10.0)
                if isinstance(tk, list):
                    items = []
                    for it in tk:
                        c = str(it.get("contract") or "")
                        if not c.endswith("_USDT") or is_density_symbol_blocked(c, "Gate", eng.config):
                            continue
                        v = _safe_float(it.get("volume_24h_quote") or it.get("volume_24h_settle"))
                        if v >= min_v:
                            items.append((c, v))
                    items.sort(key=lambda x: x[1], reverse=True)
                    tasks_meta.extend(("Futures", c, c.replace("_USDT", "USDT"), v) for c, v in items[:35])

            if eng.config["enable_spot"]:
                tk = await _fetch_json(session, "https://api.gateio.ws/api/v4/spot/tickers", timeout_sec=10.0)
                if isinstance(tk, list):
                    items = []
                    for it in tk:
                        cp = str(it.get("currency_pair") or "")
                        if not cp.endswith("_USDT") or is_density_symbol_blocked(cp, "Gate", eng.config):
                            continue
                        v = _safe_float(it.get("quote_volume"))
                        if v >= min_v:
                            items.append((cp, v))
                    items.sort(key=lambda x: x[1], reverse=True)
                    tasks_meta.extend(("Spot", cp, cp.replace("_USDT", "USDT"), v) for cp, v in items[:35])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, raw_id: str, sym: str, vol: float) -> None:
                async with sem:
                    url = (
                        f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={raw_id}&limit=100"
                        if mk == "Futures"
                        else f"https://api.gateio.ws/api/v4/spot/order_book?currency_pair={raw_id}&limit=100"
                    )
                    d = await _fetch_json(session, url)
                    if isinstance(d, dict):
                        ct = quanto_map.get(raw_id, 1.0) if mk == "Futures" else 1.0
                        await eng.process_orderbook("Gate", mk, sym, d.get("bids") or [], d.get("asks") or [], vol, ct_val=ct)

            for _ in range(18):
                if "Gate" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, r, s, v) for m, r, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(11.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[Gate Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _kucoin_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    mult_map: Dict[str, float] = {}
    while True:
        try:
            if "KuCoin" not in eng.config["exchanges"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            tasks_meta: List[Tuple[str, str, str, float]] = []

            if eng.config["enable_futures"]:
                c_data = await _fetch_json(session, "https://api-futures.kucoin.com/api/v1/contracts/active", timeout_sec=10.0)
                items = []
                for it in (c_data or {}).get("data") or []:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDTM"):
                        continue
                    clean = sym[:-1]  # *USDTM -> *USDT
                    if is_density_symbol_blocked(clean, "KuCoin", eng.config):
                        continue
                    mult_map[sym] = _safe_float(it.get("multiplier"), 1.0)
                    v = _safe_float(it.get("turnoverOf24h"))
                    if v >= min_v:
                        items.append((sym, clean, v))
                items.sort(key=lambda x: x[2], reverse=True)
                tasks_meta.extend(("Futures", s, cl, v) for s, cl, v in items[:30])

            if eng.config["enable_spot"]:
                tk = await _fetch_json(session, "https://api.kucoin.com/api/v1/market/allTickers", timeout_sec=10.0)
                items = []
                for it in ((tk or {}).get("data") or {}).get("ticker") or []:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("-USDT"):
                        continue
                    clean = sym.replace("-USDT", "USDT")
                    if is_density_symbol_blocked(clean, "KuCoin", eng.config):
                        continue
                    v = _safe_float(it.get("volValue"))
                    if v >= min_v:
                        items.append((sym, clean, v))
                items.sort(key=lambda x: x[2], reverse=True)
                tasks_meta.extend(("Spot", s, cl, v) for s, cl, v in items[:30])

            if not tasks_meta:
                await asyncio.sleep(15)
                continue

            async def _scan_one(mk: str, raw_id: str, sym: str, vol: float) -> None:
                async with sem:
                    url = (
                        f"https://api-futures.kucoin.com/api/v1/level2/depth100?symbol={raw_id}"
                        if mk == "Futures"
                        else f"https://api.kucoin.com/api/v1/market/orderbook/level2_100?symbol={raw_id}"
                    )
                    d = await _fetch_json(session, url)
                    res = (d or {}).get("data") or {}
                    if res:
                        ct = mult_map.get(raw_id, 1.0) if mk == "Futures" else 1.0
                        await eng.process_orderbook("KuCoin", mk, sym, res.get("bids") or [], res.get("asks") or [], vol, ct_val=ct)

            for _ in range(18):
                if "KuCoin" not in eng.config["exchanges"]:
                    break
                await asyncio.gather(*(_scan_one(m, r, s, v) for m, r, s, v in tasks_meta), return_exceptions=True)
                await asyncio.sleep(12.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[KuCoin Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


async def _aster_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    sem = asyncio.Semaphore(2)
    while True:
        try:
            if "Aster" not in eng.config["exchanges"] or not eng.config["enable_futures"]:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))
            f_tk = await _fetch_json(session, "https://fapi.asterdex.com/fapi/v1/ticker/24hr", timeout_sec=10.0)
            pairs: List[Tuple[str, float]] = []
            if isinstance(f_tk, list):
                for it in f_tk:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT") or is_density_symbol_blocked(sym, "Aster", eng.config):
                        continue
                    v = _safe_float(it.get("quoteVolume"))
                    if v >= min_v:
                        pairs.append((sym, v))
            pairs.sort(key=lambda x: x[1], reverse=True)
            top = pairs[:35]
            if not top:
                await asyncio.sleep(15)
                continue

            async def _scan_one(sym: str, vol: float) -> None:
                async with sem:
                    d = await _fetch_json(session, f"https://fapi.asterdex.com/fapi/v1/depth?symbol={sym}&limit=100")
                    if isinstance(d, dict):
                        await eng.process_orderbook("Aster", "Futures", sym, d.get("bids") or [], d.get("asks") or [], vol)

            for _ in range(18):
                if "Aster" not in eng.config["exchanges"] or not eng.config["enable_futures"]:
                    break
                await asyncio.gather(*(_scan_one(s, v) for s, v in top), return_exceptions=True)
                await asyncio.sleep(11.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[Aster Density] Перезапуск через 8с: %s", exc)
            await asyncio.sleep(8)


def create_density_tasks(session: aiohttp.ClientSession, eng: DensityEngine) -> List[asyncio.Task[Any]]:
    """Запускает 7 лёгких сканеров плотностей (Futures + Spot: Binance, Bybit, OKX, Bitget, Gate, KuCoin, Aster)."""
    return [
        asyncio.create_task(_binance_density_loop(session, eng)),
        asyncio.create_task(_bybit_density_loop(session, eng)),
        asyncio.create_task(_okx_density_loop(session, eng)),
        asyncio.create_task(_bitget_density_loop(session, eng)),
        asyncio.create_task(_gate_density_loop(session, eng)),
        asyncio.create_task(_kucoin_density_loop(session, eng)),
        asyncio.create_task(_aster_density_loop(session, eng)),
    ]
