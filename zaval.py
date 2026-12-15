"""
Независимый модуль детектора «Завала стакана» (Deep Wall / пачка плотностей).

Особенности:
- Полностью отдельный модуль (zaval.py), независимый от одиночных плотностей.
- Поддерживает 8 бирж: Binance, BinanceAlpha, Bybit, OKX, Bitget, Gate, KuCoin, Aster.
- Строго исключает акции, RWA, ETF, индексы, стейблкоины, фиат, нефть/газ и металлы
  (как по статическим спискам, так и по динамическим метаданным бирж).
- Отсекает обычную ликвидность (требует перекос BID/ASK >= min_imbalance и долю к 24ч обороту),
  одиночные заявки (требует пачку уровней >= min_levels) и спуфинг (выдержка min_age_sec = 5 мин).
"""

from __future__ import annotations

import json
import logging
import statistics
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from robots import is_robot_blacklisted_symbol
from upticks import extract_base_asset

logger = logging.getLogger("uptick_bot.zaval")

ALL_ZAVAL_EXCHANGES = [
    "Binance",
    "BinanceAlpha",
    "Bybit",
    "OKX",
    "Bitget",
    "Gate",
    "KuCoin",
    "Aster",
]

DEFAULT_ZAVAL_EXCHANGES = ["BinanceAlpha", "Aster", "Bitget", "KuCoin"]

# Строгий список стейблкоинов и фиата (гарантированно заблокированы)
ZAVAL_STABLECOINS: Set[str] = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDE", "USDS", "PYUSD",
    "EURC", "EURT", "EURI", "AEUR", "USD1", "RLUSD", "USDD", "USDP", "GUSD",
    "FRAX", "LUSD", "CRVUSD", "XUSD", "USDF", "USTC", "USDG", "USDY", "SUSDE",
    "USD0", "USR", "USDB", "AUSD", "EURS", "EURQ", "USDQ", "PAX", "HUSD",
    "SUSD", "MUSD", "DUSD", "ALUSD", "MIM", "UST", "CUSD", "CEUR", "BFUSD",
    "LDUSDT", "EURA", "TRYB", "IDRT", "BIDR", "BRLA", "MXNT", "ZUSD", "ZEUR",
    "EUR", "GBP", "TRY", "JPY", "AUD", "CHF", "CAD", "USD", "NZD", "CNH",
    "CNY", "HKD", "SGD", "KRW", "MXN", "ZAR", "BRL", "UAH", "RUB", "PLN",
}

# Дополнительные маркеры акций, нефти, газа и металлов
ZAVAL_FORBIDDEN_TOKENS = (
    "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "GOLD", "SILVER", "COPPER",
    "PLATINUM", "PALLADIUM", "OIL", "USOIL", "UKOIL", "BRENT", "WTI", "CRUDE",
    "NATGAS", "NGAS", "GAS", "US500", "SPX", "NAS100", "NDX", "US30", "DJI",
    "GER40", "DAX", "UK100", "JP225", "HK50",
)


class DensitySide(str, Enum):
    BID = "BID"  # Поддержка (покупка / лонг)
    ASK = "ASK"  # Сопротивление (продажа / шорт)


DEFAULT_ZAVAL_CONFIG: Dict[str, Any] = {
    "min_total_usd": 500_000.0,   # Мин. суммарный объём завала в зоне ($)
    "min_dist_pct": 0.5,          # Мин. дистанция зоны завала от текущей цены (%)
    "max_dist_pct": 10.0,         # Макс. дистанция зоны завала от текущей цены (%)
    "min_imbalance": 4.0,         # Мин. перекос сторон (заваленная / противоположная >= 4×)
    "min_vol_share_pct": 2.0,     # Мин. доля завала от 24ч оборота монеты (%)
    "min_level_usd": 20_000.0,    # Мин. объём каждого «жирного» уровня в пачке ($)
    "min_levels": 4,              # Мин. кол-во жирных уровней подряд (пачка плотностей)
    "min_age_sec": 300.0,         # 5 минут плотности не убираются -> подтверждённый завал
    "confirm_hits": 2,            # Мин. кол-во подряд подтверждённых сканов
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


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def is_zaval_symbol_blocked(symbol: str, exchange: str = "") -> bool:
    """
    Строго блокирует акции, RWA, ETF, индексы, стейблкоины, фиат, нефть, газ, металлы и тяжёлые монеты.
    """
    raw_up = (symbol or "").upper().strip()
    if not raw_up:
        return True
    base = extract_base_asset(raw_up)
    if not base:
        return True
    clean = base.replace(".", "")
    if base in ZAVAL_STABLECOINS or clean in ZAVAL_STABLECOINS:
        return True
    if (clean.endswith("USD") or clean.startswith("USD") or clean.endswith("EUR")) and len(clean) <= 6:
        return True
    if any(tok in clean for tok in ZAVAL_FORBIDDEN_TOKENS):
        return True
    # Полная проверка по статическим и динамическим спискам TradFi / акций / металлов / нефти / тяжеловесов
    if is_robot_blacklisted_symbol(raw_up, exchange):
        return True
    return False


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
    cfg["min_dist_pct"] = round(min(10.0, max(0.0, _safe_float(data.get("min_dist_pct"), cfg["min_dist_pct"]))), 2)
    cfg["max_dist_pct"] = round(min(25.0, max(0.5, _safe_float(data.get("max_dist_pct"), cfg["max_dist_pct"]))), 2)
    if cfg["max_dist_pct"] <= cfg["min_dist_pct"]:
        cfg["max_dist_pct"] = round(cfg["min_dist_pct"] + 1.0, 2)
    cfg["min_imbalance"] = round(min(50.0, max(2.0, _safe_float(data.get("min_imbalance"), cfg["min_imbalance"]))), 1)
    cfg["min_vol_share_pct"] = round(min(100.0, max(0.0, _safe_float(data.get("min_vol_share_pct"), cfg["min_vol_share_pct"]))), 2)
    cfg["min_level_usd"] = round(max(5_000.0, _safe_float(data.get("min_level_usd"), cfg["min_level_usd"])), 2)
    cfg["min_levels"] = max(2, min(30, int(_safe_float(data.get("min_levels"), cfg["min_levels"]))))
    cfg["min_age_sec"] = round(min(3600.0, max(0.0, _safe_float(data.get("min_age_sec"), cfg["min_age_sec"]))), 1)
    cfg["confirm_hits"] = max(1, min(10, int(_safe_float(data.get("confirm_hits"), cfg["confirm_hits"]))))
    cfg["repeat_hours"] = round(min(24.0, max(0.25, _safe_float(data.get("repeat_hours"), cfg["repeat_hours"]))), 2)
    side_mode = str(data.get("side_mode") or cfg["side_mode"]).strip().upper()
    cfg["side_mode"] = side_mode if side_mode in ("BOTH", "BID", "ASK") else "BOTH"
    raw_ex = data.get("exchanges")
    if isinstance(raw_ex, list):
        valid_ex = [str(e) for e in raw_ex if str(e) in ALL_ZAVAL_EXCHANGES]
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
    Отдельный детектор «Завала стакана» (пачка плотностей с одной стороны):
    - Строго фильтрует акции, стейблкоины, нефть и металлы.
    - Сравнивает суммарный объём BID и ASK в зоне min_dist_pct..max_dist_pct (до 10%).
    - Если обе стороны примерно равны (обычная ликвидность) -> пропускает.
    - Проверяет долю завала к 24ч обороту монеты и количество жирных уровней.
    - Ждёт min_age_sec (5 мин) и confirm_hits подряд, чтобы убедиться, что плотности реально не убирают.
    """

    def __init__(self, on_zaval: Callable[[ZavalEvent], Any]) -> None:
        self.on_zaval = on_zaval
        self.enabled: bool = True
        self.config: Dict[str, Any] = dict(DEFAULT_ZAVAL_CONFIG)
        # (exchange, market, symbol, side) -> (first_seen_ts, last_seen_ts, peak_usd, hits)
        self._tracked: Dict[Tuple[str, str, str, DensitySide], Tuple[float, float, float, int]] = {}
        # (exchange, market, symbol, side) -> (ts, ZavalEvent)
        self._active: Dict[Tuple[str, str, str, DensitySide], Tuple[float, ZavalEvent]] = {}
        self._history: List[Dict[str, Any]] = []
        self._hist_seq: int = 0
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
        if is_zaval_symbol_blocked(symbol, exchange):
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
        min_dist = float(cfg.get("min_dist_pct", 0.5))
        max_dist = float(cfg["max_dist_pct"])
        min_total = float(cfg["min_total_usd"])
        min_imb = float(cfg["min_imbalance"])
        min_vol_share = float(cfg["min_vol_share_pct"])
        min_lvl_usd = float(cfg.get("min_level_usd", 20_000.0))
        min_lvls = int(cfg["min_levels"])
        min_age = float(cfg["min_age_sec"])
        confirm_hits = int(cfg.get("confirm_hits", 2))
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
                if min_dist <= dist <= max_dist:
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

            # Считаем именно жирные уровни (каждый >= min_level_usd и >= 2.5× медианы противоположной стороны)
            opp_med = max(1_000.0, statistics.median(x[1] for x in (ask_lvls if side == DensitySide.BID else bid_lvls)))
            heavy_thr = max(min_lvl_usd, opp_med * 2.5, min_total * 0.04)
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
                prev = self._tracked.get(tkey)
                if prev is not None and (now - prev[1]) > 120.0:
                    self._tracked.pop(tkey, None)
                continue

            prev = self._tracked.get(tkey)
            # Если объём завала упал более чем на 35% от пика или пропадал > 120с — плотности убирали, сбрасываем таймер
            if prev is None or (now - prev[1]) > 120.0 or my_total < prev[2] * 0.65:
                first_ts = now
                peak_usd = my_total
                hits = 1
            else:
                first_ts = prev[0]
                peak_usd = max(prev[2], my_total)
                hits = prev[3] + 1

            self._tracked[tkey] = (first_ts, now, peak_usd, hits)
            age_sec = now - first_ts

            if age_sec >= min_age and hits >= confirm_hits:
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
                    self._active[tkey] = (now, ev)
                    self._hist_seq += 1
                    self._history.insert(
                        0,
                        {
                            "id": self._hist_seq,
                            "utc_time": ev.timestamp_utc,
                            "exchange": ev.exchange,
                            "market": ev.market,
                            "symbol": ev.symbol,
                            "side": ev.side.value,
                            "total_usd": ev.total_usd,
                            "opp_total_usd": ev.opp_total_usd,
                            "imbalance": ev.imbalance,
                            "levels_count": ev.levels_count,
                            "min_dist_pct": ev.min_dist_pct,
                            "max_dist_pct": ev.max_dist_pct,
                            "current_price": ev.current_price,
                            "vol_share_pct": ev.vol_share_pct,
                            "age_sec": ev.age_sec,
                            "volume_24h_usd": ev.volume_24h_usd,
                        },
                    )
                    if len(self._history) > 100:
                        del self._history[100:]
                    await self.on_zaval(ev)

    def get_active_zavals(self) -> List[ZavalEvent]:
        now = time.time()
        expired = [k for k, (ts, _) in self._active.items() if now - ts > 600.0]
        for k in expired:
            self._active.pop(k, None)
        return [ev for _, ev in self._active.values()]

    def get_history(self) -> List[Dict[str, Any]]:
        return list(self._history)
