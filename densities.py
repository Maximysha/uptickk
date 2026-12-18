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
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

import aiohttp

try:
    import orjson as _orjson
    _fast_loads = _orjson.loads
except ImportError:
    _fast_loads = json.loads

from density_config import ExchangeSettingsStore, normalize_pair
from robots import is_robot_blacklisted_symbol
from upticks import extract_base_asset
from zaval import (
    ALL_ZAVAL_EXCHANGES,
    DEFAULT_ZAVAL_CONFIG,
    DEFAULT_ZAVAL_EXCHANGES,
    DensitySide,
    ZavalEngine,
    ZavalEvent,
    is_zaval_symbol_blocked,
    normalize_zaval_config,
    zaval_matches_user_config,
)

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

ALL_DENSITY_EXCHANGES = ["Binance", "BinanceAlpha", "Bybit", "OKX", "Bitget", "Gate", "KuCoin", "Aster"]
DEFAULT_MIN_DENSITY_USD = 300_000.0

DEFAULT_EXCHANGE_THRESHOLDS: Dict[str, Dict[str, float]] = {
    "Binance": {"futures": 900_000.0, "spot": 500_000.0},
    "BinanceAlpha": {"futures": 300_000.0, "spot": 300_000.0},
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
    density_score: float = 0.0
    status: str = "CONFIRMED"  # CONFIRMED | OBSERVING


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
        settings_store: Optional[ExchangeSettingsStore] = None,
    ) -> None:
        self.on_density = on_density
        self.zaval_engine = zaval_engine
        self.settings_store: ExchangeSettingsStore = settings_store or ExchangeSettingsStore(
            exchanges=list(ALL_DENSITY_EXCHANGES)
        )
        self.config: Dict[str, Any] = normalize_density_config(None)
        # (exchange, market, symbol, side, price_str) -> (first_ts, last_ts, last_seq, hits, min_usd, max_usd, last_usd)
        self._tracked: Dict[Tuple[str, str, str, DensitySide, str], Tuple[float, float, int, int, float, float, float]] = {}
        # (exchange, market, symbol) -> монотонный счётчик сканов (защита от мигающих/фантомных стенок)
        self._scan_seq: Dict[Tuple[str, str, str], int] = {}
        # (exchange, market, symbol) -> deque[(ts, mid_price)] за 15 мин (фильтр «мёртвых» монет)
        self._price_hist: Dict[Tuple[str, str, str], Deque[Tuple[float, float]]] = {}
        # Недавно исчезнувшие стенки для фильтров Reappearing Wall и Moving Wall:
        # (exchange, market, symbol, side, price_str) -> (vanished_ts, wall_price, wall_usd)
        self._recent_vanished: Dict[Tuple[str, str, str, DensitySide, str], Tuple[float, float, float]] = {}
        # (exchange, market, symbol, side, price_str) -> last_alert_ts
        self._wall_last_alert: Dict[Tuple[str, str, str, DensitySide, str], float] = {}
        # (exchange, market, symbol, side, price_str) -> observing_alert_ts
        self._wall_observing_sent: Dict[Tuple[str, str, str, DensitySide, str], float] = {}
        # base_coin -> last_alert_ts (строгий антиспам: 1 алерт по монете раз в repeat_hours часов)
        self._coin_last_alert: Dict[str, float] = {}
        # (exchange, market, symbol, side) -> (ts, wall_price, current_price, dist_pct, wall_usd, ratio, age_sec, vol24h)
        self._active: Dict[
            Tuple[str, str, str, DensitySide],
            Tuple[float, float, float, float, float, float, float, float],
        ] = {}
        self._scans_total: int = 0
        self._alerts_total: int = 0
        self._last_heartbeat_ts: float = time.time()

    def is_exchange_market_enabled(self, exchange: str, market: str = "") -> bool:
        """Проверяет, включена ли конкретная биржа (и конкретный рынок Spot/Futures) в индивидуальных настройках."""
        if market:
            return self.settings_store.is_market_enabled(exchange, market)
        return self.settings_store.is_exchange_enabled(exchange)

    @staticmethod
    def _compute_density_score(
        wall_usd: float,
        min_wall: float,
        age_sec: float,
        conf_time: float,
        stability_ratio: float,
        ratio: float,
        dist_pct: float,
        max_dist: float,
        has_cross_ex: bool,
        has_absorption: bool,
        weights: Dict[str, float],
    ) -> float:
        """Вычисляет взвешенный Density Score (0..100) по индивидуальным весам биржи/рынка/пары."""
        w_size = float(weights.get("size", 25.0))
        w_age = float(weights.get("age", 20.0))
        w_stab = float(weights.get("stability", 15.0))
        w_rat = float(weights.get("ratio", 15.0))
        w_dist = float(weights.get("distance", 10.0))
        w_cross = float(weights.get("cross_exchange", 8.0))
        w_abs = float(weights.get("absorption", 7.0))
        total_w = max(w_size + w_age + w_stab + w_rat + w_dist + w_cross + w_abs, 1.0)

        f_size = min(1.0, (wall_usd / max(min_wall, 1.0)) / 2.0)
        f_age = 1.0 if conf_time <= 0.0 else min(1.0, age_sec / max(conf_time, 1.0))
        f_stab = max(0.0, min(1.0, stability_ratio))
        f_rat = min(1.0, ratio / 12.0)
        f_dist = max(0.0, 1.0 - (dist_pct / max(max_dist, 0.5)))
        f_cross = 1.0 if has_cross_ex else 0.0
        f_abs = 1.0 if has_absorption else 0.0

        raw = (
            w_size * f_size
            + w_age * f_age
            + w_stab * f_stab
            + w_rat * f_rat
            + w_dist * f_dist
            + w_cross * f_cross
            + w_abs * f_abs
        )
        return round(max(0.0, min(100.0, (raw / total_w) * 100.0)), 1)

    def _has_cross_exchange_wall(
        self, exchange: str, base_coin: str, side: DensitySide, wall_price: float, now: float
    ) -> bool:
        """Проверяет, есть ли активная/отслеживаемая плотность по той же монете и стороне на другой бирже."""
        for (ex, _mk, sym, sd, _pxk), tr in self._tracked.items():
            if ex == exchange or sd != side:
                continue
            if (now - tr[1]) > 120.0:
                continue
            if extract_base_asset(sym) == base_coin:
                try:
                    other_px = float(_pxk)
                except ValueError:
                    continue
                if wall_price > 0 and abs(other_px - wall_price) / wall_price <= 0.015:
                    return True
        return False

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
        now_override: Optional[float] = None,
    ) -> None:
        if not bids or not asks:
            return
        if self.zaval_engine is not None:
            await self.zaval_engine.process_orderbook(
                exchange, market, symbol, bids, asks, volume_24h_usd, ct_val=ct_val
            )

        # Разрешаем иерархические настройки: Pair > Market > Exchange > Global
        eff = self.settings_store.resolve(exchange, market, symbol)
        if not eff.get("enabled", True):
            return
        is_spot = str(market).lower() == "spot"
        if is_spot and not eff.get("spot_enabled", True):
            return
        if not is_spot and not eff.get("futures_enabled", True):
            return

        cfg = self.config
        if is_density_symbol_blocked(symbol, exchange, cfg):
            return

        base_coin = extract_base_asset(symbol) or symbol
        norm_sym = normalize_pair(symbol)
        excluded_coins = eff.get("excluded_coins") or []
        if base_coin in excluded_coins or norm_sym in excluded_coins:
            return
        allowed_pairs = eff.get("allowed_pairs") or []
        if allowed_pairs and norm_sym not in allowed_pairs and base_coin not in allowed_pairs:
            return

        if volume_24h_usd < float(eff.get("min_vol24h", 500_000.0)):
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

        # Индивидуальные параметры (учитывая и legacy coin_overrides из Mini App)
        base_min_wall = float(eff.get("min_wall_usd", 300_000.0))
        max_dist = float(eff.get("max_dist_pct", 10.0))
        conf_time = max(float(eff.get("confirmation_time_sec", 300.0)), float(eff.get("min_age_sec", 300.0)))
        if isinstance(cfg.get("coin_overrides"), dict) and base_coin in cfg["coin_overrides"]:
            ov_w, ov_d, ov_a = get_coin_density_params(cfg, exchange, market, symbol)
            base_min_wall, max_dist, conf_time = ov_w, ov_d, ov_a

        min_ratio = float(eff.get("min_ratio", 5.0))
        repeat_sec = float(eff.get("repeat_hours", 3.0)) * 3600.0
        max_vol_chg = float(eff.get("max_volume_change_pct", 35.0)) / 100.0
        max_px_move = float(eff.get("max_price_move_pct", 0.15))
        use_moving_flt = bool(eff.get("filter_moving_wall", True))
        use_spoof_flt = bool(eff.get("filter_spoof_behavior", True))
        use_flash_flt = bool(eff.get("filter_flash_wall", True))
        use_reappear_flt = bool(eff.get("filter_reappearing_wall", True))
        use_cancel_an = bool(eff.get("analyze_cancellations", True))
        use_abs_det = bool(eff.get("detect_absorption", True))
        req_cross_ex = bool(eff.get("cross_exchange_confirm", False))
        score_weights = eff.get("score_weights") or {}
        notify_enabled = bool(eff.get("notify_enabled", True))
        notify_confirmed_only = bool(eff.get("notify_confirmed_only", True))
        notify_observing = bool(eff.get("notify_observing", False))
        notify_min_score = float(eff.get("notify_min_score", 65.0))
        now = time.time() if now_override is None else float(now_override)

        seen_keys: Set[Tuple[str, str, str, DensitySide, str]] = set()
        pkey = (exchange, market, symbol)
        seq = self._scan_seq.get(pkey, 0) + 1
        self._scan_seq[pkey] = seq
        self._scans_total += 1
        if now - self._last_heartbeat_ts >= 300.0:
            self._last_heartbeat_ts = now
            logger.info(
                "[DensityEngine] Работает: сканов=%s, отслеживается стенок=%s, активных=%s, алертов=%s",
                self._scans_total,
                len(self._tracked),
                len(self._active),
                self._alerts_total,
            )

        # История цены за 15 минут — отсекаем «мёртвые» монеты, которые не ходят
        ph = self._price_hist.get(pkey)
        if ph is None:
            ph = deque(maxlen=60)
            self._price_hist[pkey] = ph
        ph.append((now, mid))
        while ph and (now - ph[0][0]) > 900.0:
            ph.popleft()

        price_span_sec = (now - ph[0][0]) if len(ph) >= 2 else 0.0
        if len(ph) >= 2:
            pxs = [x[1] for x in ph]
            min_px, max_px = min(pxs), max(pxs)
            coin_range_pct = ((max_px - min_px) / min_px) * 100.0 if min_px > 0 else 0.0
        else:
            coin_range_pct = 0.0

        # Жёсткий анти-ММ фильтр ренджа: отсекаем монеты, стоящие в одном узком рендже / флэте под ММ
        is_dead_coin = (
            (len(ph) >= 4 and price_span_sec >= 120.0 and coin_range_pct < 0.45)
            or (len(ph) >= 8 and price_span_sec >= 600.0 and coin_range_pct < 0.85)
        )

        def _parse_side(levels: List[Any]) -> List[Tuple[float, float, str]]:
            out: List[Tuple[float, float, str]] = []
            for lvl in levels[:100]:
                px, qty = _extract_px_qty(lvl)
                if px > 0 and qty > 0:
                    out.append((px, px * qty * ct_val, f"{px:g}"))
            return out

        bid_lvls = _parse_side(bids)
        ask_lvls = _parse_side(asks)

        parsed_sides: List[Tuple[DensitySide, List[Tuple[float, float, str]], List[Tuple[float, float, str]]]] = []
        if eff.get("buy_enabled", True):
            parsed_sides.append((DensitySide.BID, bid_lvls, ask_lvls))
        if eff.get("sell_enabled", True):
            parsed_sides.append((DensitySide.ASK, ask_lvls, bid_lvls))

        min_hits_req = 1 if (conf_time <= 0.0 or not use_flash_flt) else (2 if conf_time <= 30.0 else 3)

        for side, lvls, opp_lvls in parsed_sides:
            if len(lvls) < 3:
                continue
            is_buy_side = side == DensitySide.BID
            side_min_wall = float(eff.get("buy_min_wall_usd" if is_buy_side else "sell_min_wall_usd", 0.0)) or base_min_wall
            side_min_score = float(eff.get("buy_min_score" if is_buy_side else "sell_min_score", 0.0)) or float(
                eff.get("min_density_score", 65.0)
            )
            side_notify_ok = notify_enabled and bool(eff.get("notify_buy" if is_buy_side else "notify_sell", True))

            med_usd = max(500.0, statistics.median(x[1] for x in lvls))
            best_cand: Optional[Tuple[float, float, float, float, float, str, float, str]] = None

            for px, usd, px_key in lvls:
                dist_pct = abs(px - mid) / mid * 100.0
                if dist_pct > max_dist:
                    continue
                if usd < side_min_wall:
                    continue
                ratio = usd / med_usd
                if ratio < min_ratio:
                    continue

                tkey = (exchange, market, symbol, side, px_key)
                seen_keys.add(tkey)
                prev = self._tracked.get(tkey)
                if prev is None or prev[2] < seq - 1 or (now - prev[1]) > 120.0:
                    # Фильтр Reappearing Wall: стенка недавно пропала на этой же цене и снова вернулась
                    if use_reappear_flt:
                        van = self._recent_vanished.get(tkey)
                        if van is not None and (now - van[0]) <= 180.0:
                            continue
                    # Фильтр Moving Wall: недавно пропала похожая стенка на соседней цене (переставление)
                    if use_moving_flt:
                        is_moved = False
                        for (vex, vmk, vsym, vsd, _vpk), (vts, vpx, vusd) in self._recent_vanished.items():
                            if vex == exchange and vmk == market and vsym == symbol and vsd == side and (now - vts) <= 90.0:
                                px_shift = abs(px - vpx) / max(vpx, 1e-12) * 100.0
                                if max_px_move < px_shift <= 1.5 and 0.65 * vusd <= usd <= 1.45 * vusd:
                                    is_moved = True
                                    break
                        if is_moved:
                            continue
                    first_ts = now
                    hits = 1
                    min_u = usd
                    max_u = usd
                    self._wall_last_alert.pop(tkey, None)
                    self._wall_observing_sent.pop(tkey, None)
                else:
                    min_u = min(prev[4], usd)
                    max_u = max(prev[5], usd)
                    prev_usd = prev[6]
                    # Анализ отмен / скачков объёма (> max_volume_change_pct)
                    drop_ratio = (prev_usd - usd) / max(prev_usd, 1.0) if prev_usd > 0 else 0.0
                    is_sudden_cancel = use_cancel_an and dist_pct > 0.4 and drop_ratio > max_vol_chg
                    if is_sudden_cancel or (max_u > 0.0 and (min_u / max_u) < (1.0 - max_vol_chg)):
                        first_ts = now
                        hits = 1
                        min_u = usd
                        max_u = usd
                        self._wall_last_alert.pop(tkey, None)
                        self._wall_observing_sent.pop(tkey, None)
                    else:
                        first_ts = prev[0]
                        hits = prev[3] + 1

                self._tracked[tkey] = (first_ts, now, seq, hits, min_u, max_u, usd)
                age_sec = now - first_ts
                stability_ratio = (min_u / max_u) if max_u > 0.0 else 1.0

                # Анти-ММ / Spoof-like Behavior (двусторонний ММ-рендж / зеркало + клонированная сетка)
                if use_spoof_flt:
                    d_lo = max(0.0, dist_pct * 0.4 - 0.3)
                    d_hi = dist_pct * 1.8 + 0.6
                    opp_mirror_max = 0.0
                    for o_px, o_usd, _ in opp_lvls:
                        o_dist = abs(o_px - mid) / mid * 100.0
                        if d_lo <= o_dist <= d_hi and o_usd > opp_mirror_max:
                            opp_mirror_max = o_usd
                    if opp_mirror_max >= usd * 0.45:
                        continue
                    same_size_peers = sum(1 for _, s_usd, _ in lvls if 0.80 * usd <= s_usd <= 1.20 * usd)
                    if same_size_peers >= 3:
                        continue

                # Фильтр «мёртвой» / ренджевой монеты и недостижимой дальней стенки
                if is_dead_coin:
                    continue
                if dist_pct > 1.5 and len(ph) >= 4 and price_span_sec >= 120.0 and dist_pct > coin_range_pct * 4.0:
                    continue

                has_cross = self._has_cross_exchange_wall(exchange, base_coin, side, px, now)
                if req_cross_ex and not has_cross:
                    continue
                has_abs = use_abs_det and dist_pct <= 0.45 and hits >= 2

                score = self._compute_density_score(
                    wall_usd=usd,
                    min_wall=side_min_wall,
                    age_sec=age_sec,
                    conf_time=conf_time,
                    stability_ratio=stability_ratio,
                    ratio=ratio,
                    dist_pct=dist_pct,
                    max_dist=max_dist,
                    has_cross_ex=has_cross,
                    has_absorption=has_abs,
                    weights=score_weights,
                )

                is_confirmed = age_sec >= conf_time and hits >= min_hits_req and score >= side_min_score
                is_observing = (
                    not is_confirmed
                    and notify_observing
                    and not notify_confirmed_only
                    and age_sec >= min(30.0, conf_time * 0.25)
                    and hits >= 2
                    and score >= max(30.0, side_min_score * 0.75)
                    and tkey not in self._wall_observing_sent
                )

                if is_confirmed:
                    if best_cand is None or best_cand[7] != "CONFIRMED" or usd > best_cand[2]:
                        best_cand = (px, dist_pct, usd, ratio, age_sec, px_key, score, "CONFIRMED")
                elif is_observing and best_cand is None:
                    best_cand = (px, dist_pct, usd, ratio, age_sec, px_key, score, "OBSERVING")

            if best_cand is not None:
                w_px, d_pct, w_usd, rat, age_s, px_key, d_score, ev_status = best_cand
                akey = (exchange, market, symbol, side)
                tkey = (exchange, market, symbol, side, px_key)
                if ev_status == "CONFIRMED":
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

                if not side_notify_ok or d_score < notify_min_score:
                    continue

                if ev_status == "OBSERVING":
                    self._wall_observing_sent[tkey] = now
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
                        is_repeat=False,
                        density_score=d_score,
                        status="OBSERVING",
                    )
                    await self.on_density(ev)
                else:
                    last_coin_ts = self._coin_last_alert.get(f"{exchange}:{market}:{base_coin}", 0.0)
                    if (now - last_coin_ts) >= repeat_sec:
                        last_wall_ts = self._wall_last_alert.get(tkey, 0.0)
                        is_repeat = last_wall_ts > 0.0
                        self._coin_last_alert[f"{exchange}:{market}:{base_coin}"] = now
                        self._wall_last_alert[tkey] = now
                        self._alerts_total += 1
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
                            density_score=d_score,
                            status="CONFIRMED",
                        )
                        await self.on_density(ev)

        # Мгновенно удаляем исчезнувшие/мигающие стенки по этой паре и запоминаем для Reappearing/Moving Wall
        stale = [
            k
            for k in self._tracked
            if k[0] == exchange and k[1] == market and k[2] == symbol and k not in seen_keys
        ]
        for k in stale:
            tr = self._tracked.pop(k, None)
            self._wall_last_alert.pop(k, None)
            self._wall_observing_sent.pop(k, None)
            if tr is not None:
                try:
                    self._recent_vanished[k] = (now, float(k[4]), tr[6])
                except ValueError:
                    pass
        # Чистим старую память исчезнувших стенок (> 200с)
        if len(self._recent_vanished) > 500:
            old_v = [k for k, v in self._recent_vanished.items() if (now - v[0]) > 200.0]
            for k in old_v:
                self._recent_vanished.pop(k, None)

    def get_active_densities(
        self,
    ) -> List[Tuple[str, str, str, DensitySide, float, float, float, float, float, float, float]]:
        now = time.time()
        expired = [k for k, v in self._active.items() if (now - v[0]) > 150.0]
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
            return _fast_loads(await resp.read())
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


async def _binance_alpha_density_loop(session: aiohttp.ClientSession, eng: DensityEngine) -> None:
    """
    Сканер плотностей в стакане Binance Alpha (Spot-стаканы через публичный bapi alpha-trade/fullDepth).
    Список токенов и 24ч оборот загружаются из alpha/all/token/list, стаканы опрашиваются бережно (Semaphore(2)).
    """
    sem = asyncio.Semaphore(2)
    alpha_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "application/json",
    }
    while True:
        try:
            alpha_for_den = "BinanceAlpha" in eng.config["exchanges"] and eng.config["enable_spot"]
            alpha_for_zav = bool(
                eng.zaval_engine
                and eng.zaval_engine.enabled
                and "BinanceAlpha" in eng.zaval_engine.config.get("exchanges", [])
            )
            if not alpha_for_den and not alpha_for_zav:
                await asyncio.sleep(5)
                continue
            min_v = max(100_000.0, float(eng.config["min_vol24h"]))

            token_list_url = "https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list"
            async with session.get(
                token_list_url,
                headers=alpha_headers,
                timeout=aiohttp.ClientTimeout(total=12.0),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(15)
                    continue
                t_data = await resp.json()

            raw_tokens = (t_data or {}).get("data") or []
            pairs: List[Tuple[str, str, float]] = []
            seen_alpha: Set[str] = set()
            for it in raw_tokens if isinstance(raw_tokens, list) else []:
                alpha_id = str(it.get("alphaId") or "").strip()
                base_sym = str(it.get("symbol") or "").upper().strip()
                if not alpha_id or not base_sym or alpha_id in seen_alpha:
                    continue
                if bool(it.get("offline")) or bool(it.get("cexOffDisplay")):
                    continue
                display_sym = f"{base_sym}USDT" if not base_sym.endswith("USDT") else base_sym
                if is_density_symbol_blocked(display_sym, "BinanceAlpha", eng.config):
                    continue
                v = _safe_float(it.get("volume24h") or it.get("quoteVolume24h") or it.get("turnover24h"))
                if v >= min_v:
                    seen_alpha.add(alpha_id)
                    pairs.append((f"{alpha_id}USDT", display_sym, v))

            pairs.sort(key=lambda x: x[2], reverse=True)
            top = pairs[:35]
            if not top:
                await asyncio.sleep(20)
                continue

            async def _scan_one(api_sym: str, display_sym: str, vol: float) -> None:
                async with sem:
                    url = f"https://www.binance.com/bapi/defi/v1/public/alpha-trade/fullDepth?symbol={api_sym}&limit=100"
                    try:
                        async with session.get(
                            url,
                            headers=alpha_headers,
                            timeout=aiohttp.ClientTimeout(total=8.0),
                        ) as d_resp:
                            if d_resp.status != 200:
                                return
                            d = await d_resp.json()
                    except Exception:
                        return
                    if not isinstance(d, dict):
                        return
                    book = d.get("data") if isinstance(d.get("data"), dict) else d
                    bids = book.get("bids") or []
                    asks = book.get("asks") or []
                    if bids and asks:
                        await eng.process_orderbook("BinanceAlpha", "Spot", display_sym, bids, asks, vol)

            for _ in range(18):
                a_den = "BinanceAlpha" in eng.config["exchanges"] and eng.config["enable_spot"]
                a_zav = bool(
                    eng.zaval_engine
                    and eng.zaval_engine.enabled
                    and "BinanceAlpha" in eng.zaval_engine.config.get("exchanges", [])
                )
                if not a_den and not a_zav:
                    break
                await asyncio.gather(*(_scan_one(a, ds, v) for a, ds, v in top), return_exceptions=True)
                await asyncio.sleep(12.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[BinanceAlpha Density] Перезапуск через 10с: %s", exc)
            await asyncio.sleep(10)


def create_density_tasks(session: aiohttp.ClientSession, eng: DensityEngine) -> List[asyncio.Task[Any]]:
    """Запускает 8 лёгких сканеров плотностей (Futures + Spot: Binance, BinanceAlpha, Bybit, OKX, Bitget, Gate, KuCoin, Aster)."""
    return [
        asyncio.create_task(_binance_density_loop(session, eng)),
        asyncio.create_task(_binance_alpha_density_loop(session, eng)),
        asyncio.create_task(_bybit_density_loop(session, eng)),
        asyncio.create_task(_okx_density_loop(session, eng)),
        asyncio.create_task(_bitget_density_loop(session, eng)),
        asyncio.create_task(_gate_density_loop(session, eng)),
        asyncio.create_task(_kucoin_density_loop(session, eng)),
        asyncio.create_task(_aster_density_loop(session, eng)),
    ]
