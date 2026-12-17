"""
Профессиональный WebSocket-детектор алгоритмических покупателей и продавцов
(«Покупаш / Продаваш») на базе количественного ядра algo_core.py.

Мониторинг (каждая биржа и тип рынка статистически независимы):
- SPOT ONLY: Binance, Bybit, OKX
- SPOT AND FUTURES: Gate.io, Bitget, Aster, KuCoin

Полностью исключает акции, RWA, ETF, металлы, нефть/газ, форекс,
тяжёлые монеты и стейблкоины (динамически через API бирж + ручные списки).
Поддерживает SHADOW MODE (ROBOT_SHADOW_MODE=1 по умолчанию) для сбора и
валидации сигналов без отправки уведомлений в Discord до калибровки.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import aiohttp

try:
    import orjson as _orjson
    _fast_loads = _orjson.loads
except ImportError:
    _fast_loads = json.loads

from algo_core import AlgoDetectionCore, DetectionOutput

logger = logging.getLogger("uptick_bot.robots")

# ==================== КОНФИГ ПОКУПАШ / ПРОДАВАШ ====================

ALL_ROBOT_EXCHANGES = ["Binance", "BinanceAlpha", "Bybit", "OKX", "Bitget", "Gate", "Aster", "KuCoin"]
SPOT_ONLY_EXCHANGES = {"Binance", "BinanceAlpha", "Bybit", "OKX", "Bitget"}
SPOT_AND_FUTURES_EXCHANGES = {"Gate", "Aster", "KuCoin"}

DEFAULT_MIN_ROBOT_USD = 60_000.0

DEFAULT_ROBOT_CONFIG: Dict[str, Any] = {
    "window_sec": 60.0,
    "min_print_usd": 1.0,          # Агрегируем ВСЕ принты (включая $6, $10, $50 и выше)
    "max_print_usd": 0.0,          # 0 = без верхнего лимита
    "min_total_usd": 60000.0,      # Обязательный минимум $60,000 направленного объёма за 60с
    "min_prints": 6,
    "min_interval_sec": 0.10,
    "max_interval_sec": 30.0,
    "min_dominance": 66.0,
    "min_vol24h": 250000.0,
    "cooldown_sec": 180.0,
    "side_mode": "BOTH",           # BOTH | BUY | SELL
    "strict_pattern": True,
    "exchanges": list(ALL_ROBOT_EXCHANGES),
    "fdr_alpha": 0.05,
    "min_anomaly_score": 4.2,
    "min_confirmations": 3,
}

# Тяжёлые крипто-монеты, обёрнутые токены, стейблкоины и фиат
ROBOT_HEAVY_AND_STABLE: Set[str] = {
    "BTC", "XBT", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "TRX", "AVAX",
    "TON", "SHIB", "PEPE", "DOT", "LINK", "LTC", "BCH", "SUI", "XLM", "UNI",
    "NEAR", "APT", "ETC", "ICP", "HBAR", "ZEC", "PUMP", "AAVE", "ARB", "OP",
    "FIL", "ATOM", "POL", "MATIC", "TAO", "WLD", "ENA", "ONDO", "VET", "ALGO",
    "CRO", "MNT", "KAS", "RENDER", "RNDR", "FET", "INJ", "STX", "IMX", "SEI",
    "TIA", "JUP", "WIF", "BONK", "FLOKI", "TRUMP", "HYPE", "XMR", "OKB", "BGB",
    "CRV", "LDO", "MKR", "SKY", "PENDLE", "EIGEN", "ENS", "SAND", "MANA", "AXS",
    "GRT", "RUNE", "THETA", "FLOW", "NEO", "EOS", "IOTA", "XTZ", "QNT", "CAKE",
    "PYTH", "JTO", "STRK", "ZK", "ZRO", "PENGU", "VIRTUAL", "FARTCOIN", "PI",
    "IP", "WLFI", "ASTER", "ORDI", "SATS", "LUNC", "BTT", "XEC", "JASMY",
    "DASH", "BSV", "BERA", "KAITO", "BOME", "NOT", "DOGS", "GALA", "CHZ",
    "SNX", "COMP", "DYDX", "GMX", "CFX", "APE", "EGLD", "MINA", "KAVA",
    "SOLX", "BTCX", "ETHX", "XRPX", "BNBX", "ADAX", "SUIX", "DOGE2",
    "BTCDOM", "DEFI",
    "WBTC", "WETH", "STETH", "WSTETH", "BNSOL", "CBETH", "WBETH", "MSOL",
    "JITOSOL", "EZETH", "WEETH", "CBBTC", "TBTC",
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDE", "USDS", "PYUSD",
    "EURC", "EURT", "EURI", "AEUR", "USD1", "RLUSD", "USDD", "USDP", "GUSD",
    "FRAX", "LUSD", "CRVUSD", "XUSD", "USDF", "USTC", "USDG", "USDY", "SUSDE",
    "USD0", "USR", "USDB", "AUSD", "EURS", "EURQ", "USDQ", "PAX", "HUSD",
    "SUSD", "MUSD", "DUSD", "ALUSD", "MIM", "UST", "CUSD", "CEUR", "BFUSD",
    "LDUSDT", "EURA", "TRYB", "IDRT", "BIDR", "BRLA", "MXNT", "ZUSD", "ZEUR",
    "EUR", "GBP", "TRY", "JPY", "AUD", "CHF", "CAD", "USD", "NZD", "CNH",
    "CNY", "HKD", "SGD", "KRW", "MXN", "ZAR", "BRL", "DXY", "U", "UAH", "RUB", "PLN",
}

ROBOT_TRADFI_STATIC: Set[str] = {
    "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "GOLD", "SILVER", "COPPER",
    "PLATINUM", "PALLADIUM", "XCU", "XAL", "XNI", "XZN", "SLV", "GLD", "IAU",
    "GDX", "GDXJ", "PPLT", "PALL", "CPER", "HG", "GC", "SI",
    "USOIL", "UKOIL", "WTI", "BRENT", "CRUDE", "OIL", "CL", "USO", "BNO",
    "NATGAS", "NGAS", "UNG", "BOIL", "KOLD", "GAS", "CORN", "WHEAT", "SOYB",
    "SUGAR", "COFFEE", "COCOA", "COTTON", "URANIUM", "URA", "XLE",
    "SPY", "QQQ", "DIA", "IWM", "VOO", "VTI", "TQQQ", "SQQQ", "SOXL", "SOXS",
    "UPRO", "SPXU", "UVXY", "VIX", "TLT", "TMF", "HYG", "LQD", "EEM", "FXI",
    "KWEB", "ARKK", "XLF", "XLK", "XLV", "XLI", "XLP", "XLY", "XLU", "SMH",
    "US500", "SPX", "SPX500", "NAS100", "NDX", "USTEC", "US30", "DJI", "DJ30",
    "US2000", "RUT", "GER40", "DAX", "DE40", "UK100", "FTSE", "JP225", "NIKKEI",
    "HK50", "HSI", "FR40", "EU50", "CN50", "A50", "MAG7", "FAANG",
    "AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOG", "GOOGL", "META", "NFLX",
    "AMD", "INTC", "AVGO", "QCOM", "MU", "TSM", "ASML", "ARM", "ORCL", "CRM",
    "ADBE", "CSCO", "IBM", "NOW", "SNOW", "PLTR", "APP", "SMCI", "DELL", "HPE",
    "COIN", "MSTR", "HOOD", "MARA", "RIOT", "CLSK", "CRCL", "SQ", "XYZ", "PYPL",
    "V", "MA", "JPM", "BAC", "GS", "MS", "C", "WFC", "BLK", "SCHW", "BRK",
    "BRKA", "BRKB", "BABA", "JD", "PDD", "BIDU", "NIO", "XPEV", "LI", "BILI",
    "FUTU", "TCEHY", "DIS", "CMCSA", "SPOT", "ROKU", "RBLX", "UBER", "LYFT",
    "ABNB", "DASH", "SHOP", "SE", "MELI", "WMT", "COST", "TGT", "HD", "LOW",
    "NKE", "SBUX", "MCD", "KO", "PEP", "PG", "JNJ", "PFE", "MRNA", "LLY",
    "NVO", "UNH", "ABBV", "MRK", "BMY", "GILD", "AMGN", "XOM", "CVX", "OXY",
    "SLB", "COP", "BA", "LMT", "RTX", "GE", "CAT", "DE", "HON", "UPS", "FDX",
    "F", "GM", "TM", "RIVN", "LCID", "GME", "AMC", "DJT", "RDDT", "SNAP",
    "PINS", "ZM", "DOCU", "OKTA", "CRWD", "PANW", "ZS", "NET", "DDOG", "MDB",
    "U", "TTD", "AFRM", "SOFI", "UPST", "NU", "SVV", "SNDK", "SNDKB", "WDC",
    "STX", "ANET", "VRT", "VST", "CEG", "OKLO", "SMR", "IONQ", "RGTI", "QBTS",
    "RKLB", "ASTS", "LUNR", "HIMS", "TEM", "CVNA", "CAVA", "CMG", "DUOL",
}

_dynamic_tradfi_pairs: Set[Tuple[str, str]] = set()
_dynamic_tradfi_bases: Set[str] = set()

_TRADFI_KEYWORDS = (
    "STOCK", "EQUITY", "EQUITIES", "RWA", "TRADFI", "TRADIFI", "METAL",
    "GOLD", "SILVER", "OIL", "COMMODIT", "FOREX", "FX", "ETF", "INDEX",
    "INDICES", "SHARE", "ENERGY", "PRECIOUS",
)


class RobotSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass
class RobotEvent:
    exchange: str
    symbol: str
    side: RobotSide
    price: float
    total_usd: float
    prints_count: int
    avg_print_usd: float
    avg_interval_sec: float
    dominance_pct: float
    volume_24h_usd: float
    timestamp_utc: str
    window_sec: int = 30
    # Extended professional algorithmic detection fields (Section 8)
    market_type: str = "FUTURES"            # "SPOT" | "FUTURES"
    event_id: str = ""
    activation_time_utc: str = ""
    activity_duration_sec: float = 0.0
    execution_frequency_per_min: float = 0.0
    delta_usd: float = 0.0
    volume_acceleration: float = 1.0
    statistical_anomaly_score: float = 0.0
    price_impact_pct: float = 0.0
    absorption_status: str = ""
    independent_confirmations: List[str] = field(default_factory=list)
    confidence: float = 0.0
    fdr_q_value: float = 1.0
    event_status: str = "CONFIRMED"         # "CONFIRMED" | "ACCELERATING" | "TERMINATED"
    explanation: str = ""


# ==================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ====================

def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(val))
    except (TypeError, ValueError):
        return default


def _is_shadow_mode_enabled() -> bool:
    raw = str(os.getenv("ROBOT_SHADOW_MODE", "0")).strip().lower()
    return raw in ("1", "true", "yes", "on")


def _extract_base(symbol: str) -> str:
    s = (symbol or "").upper().strip()
    if not s:
        return ""
    for sep in ("-USDT-SWAP", "-USD-SWAP", "_USDT", "-USDT", "/USDT", "_USDC", "-USDC"):
        if s.endswith(sep):
            s = s[: -len(sep)]
            break
    else:
        for suf in ("USDTM", "USDT", "USDC", "BUSD", "PERP"):
            if s.endswith(suf) and len(s) > len(suf):
                s = s[: -len(suf)]
                break
    s = re.sub(r"^(1000000|100000|10000|1000|100|10|1M|K)(?=[A-Z])", "", s)
    s = re.sub(r"[^A-Z0-9.]", "", s)
    return s


def _normalize_pair_key(symbol: str) -> str:
    s = (symbol or "").upper().strip()
    s = s.replace("-USDT-SWAP", "USDT").replace("_USDT", "USDT").replace("-USDT", "USDT")
    if s.endswith("USDTM"):
        s = s[:-1]
    return s


def is_robot_blacklisted_symbol(symbol: str, exchange: str = "") -> bool:
    raw_up = (symbol or "").upper().strip()
    if not raw_up:
        return True

    pair_key = _normalize_pair_key(raw_up)
    if exchange and (exchange, pair_key) in _dynamic_tradfi_pairs:
        return True
    if ("", pair_key) in _dynamic_tradfi_pairs:
        return True

    if re.match(r"^R[A-Z]{2,6}(USDT|USDC|_USDT|-USDT)", raw_up) and (
        symbol.startswith("r") or _extract_base(raw_up)[1:] in ROBOT_TRADFI_STATIC
    ):
        return True

    base = _extract_base(raw_up)
    if not base:
        return True

    clean = base.replace(".", "")
    if base in ROBOT_HEAVY_AND_STABLE or clean in ROBOT_HEAVY_AND_STABLE:
        return True
    if base in ROBOT_TRADFI_STATIC or clean in ROBOT_TRADFI_STATIC:
        return True
    if base in _dynamic_tradfi_bases or clean in _dynamic_tradfi_bases:
        return True

    # Жёсткая отсечка любых стейблкоинов и фиата (USD*, *USD, *EUR)
    if (clean.endswith("USD") or clean.startswith("USD") or clean.endswith("EUR")) and len(clean) <= 6:
        return True

    # Явные маркеры металлов, нефти, газа, индексов, акций и ETF
    if any(
        tok in clean
        for tok in (
            "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "GOLD", "SILVER", "COPPER",
            "PLATINUM", "PALLADIUM", "OIL", "BRENT", "WTI", "NATGAS", "US500", "NAS100",
            "SPX500", "STOCK", "ETF",
        )
    ):
        return True

    # Префиксы токенизированных акций / ETF / RWA (XSOXL, XNVDA, XTSLA, RNVDA, BNVDA и т.п.)
    for pref in ("X", "R", "B", "O", "T"):
        if len(clean) >= 3 and clean.startswith(pref):
            stem_p = clean[len(pref):]
            if stem_p in ROBOT_TRADFI_STATIC or stem_p in ROBOT_HEAVY_AND_STABLE or stem_p in _dynamic_tradfi_bases:
                return True

    # Суффиксы токенизированных акций (NVDAB, SOXLB, TSLAB, NVDAX, AAPLON...) и плечевых токенов (3L/3S/5L/5S/UP/DOWN)
    for suf in ("ON", "X", "B", "S", "T", "M", "2L", "2S", "3L", "3S", "4L", "4S", "5L", "5S", "UP", "DOWN", "BULL", "BEAR"):
        if len(clean) >= len(suf) + 2 and clean.endswith(suf):
            stem = clean[: -len(suf)]
            if stem in ROBOT_TRADFI_STATIC or stem in ROBOT_HEAVY_AND_STABLE or stem in _dynamic_tradfi_bases:
                return True
            # Комбинация префикс + суффикс (например XSOXLB, RNVDAB)
            if len(stem) >= 3 and stem[0] in ("X", "R", "B", "O", "T"):
                inner = stem[1:]
                if inner in ROBOT_TRADFI_STATIC or inner in ROBOT_HEAVY_AND_STABLE or inner in _dynamic_tradfi_bases:
                    return True
            if suf in ("2L", "2S", "3L", "3S", "4L", "4S", "5L", "5S", "BULL", "BEAR"):
                return True

    return False


def _has_tradfi_keyword(text: Any) -> bool:
    up = str(text or "").upper()
    if not up:
        return False
    return any(k in up for k in _TRADFI_KEYWORDS)


async def refresh_tradfi_metadata(session: aiohttp.ClientSession) -> None:
    new_pairs: Set[Tuple[str, str]] = set()
    new_bases: Set[str] = set()

    def mark_tradfi(ex: str, sym: str) -> None:
        if not sym:
            return
        pk = _normalize_pair_key(sym)
        if pk:
            new_pairs.add((ex, pk))
            new_pairs.add(("", pk))
        b = _extract_base(sym)
        if b and len(b) >= 2:
            new_bases.add(b)
            new_bases.add(b.replace(".", ""))

    async def fetch_bitget() -> None:
        try:
            url = "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            for it in data.get("data") or []:
                sym = str(it.get("symbol") or "")
                is_rwa = str(it.get("isRwa") or "").upper() == "YES"
                if (
                    is_rwa
                    or _has_tradfi_keyword(it.get("symbolType"))
                    or _has_tradfi_keyword(it.get("category"))
                    or _has_tradfi_keyword(it.get("baseCoin"))
                ):
                    mark_tradfi("Bitget", sym)
        except Exception as exc:
            logger.debug("[TradFi] Bitget metadata skip: %s", exc)

    async def fetch_binance_like(ex_name: str, url: str) -> None:
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            for s in data.get("symbols") or []:
                sym = str(s.get("symbol") or "")
                ctype = str(s.get("contractType") or "").upper()
                utype = str(s.get("underlyingType") or "").upper()
                sub = " ".join(str(x) for x in (s.get("underlyingSubType") or []))
                if (
                    _has_tradfi_keyword(ctype)
                    or (utype and utype != "COIN")
                    or _has_tradfi_keyword(sub)
                ):
                    mark_tradfi(ex_name, sym)
        except Exception as exc:
            logger.debug("[TradFi] %s metadata skip: %s", ex_name, exc)

    async def fetch_bybit() -> None:
        try:
            url = "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            for it in (data.get("result") or {}).get("list") or []:
                sym = str(it.get("symbol") or "")
                if (
                    _has_tradfi_keyword(it.get("symbolType"))
                    or _has_tradfi_keyword(it.get("contractType"))
                    or _has_tradfi_keyword(it.get("displayName"))
                ):
                    mark_tradfi("Bybit", sym)
        except Exception as exc:
            logger.debug("[TradFi] Bybit metadata skip: %s", exc)

    async def fetch_okx() -> None:
        try:
            url = "https://www.okx.com/api/v5/public/instruments?instType=SWAP"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            for it in data.get("data") or []:
                iid = str(it.get("instId") or "")
                cat = str(it.get("instCategory") or "")
                if (cat and cat != "1") or _has_tradfi_keyword(it.get("instFamily")):
                    mark_tradfi("OKX", iid)
        except Exception as exc:
            logger.debug("[TradFi] OKX metadata skip: %s", exc)

    async def fetch_gate() -> None:
        try:
            url = "https://api.gateio.ws/api/v4/futures/usdt/contracts"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            if isinstance(data, list):
                for it in data:
                    c = str(it.get("name") or "")
                    if (
                        _has_tradfi_keyword(it.get("contract_type"))
                        or _has_tradfi_keyword(it.get("category"))
                        or _has_tradfi_keyword(it.get("tag"))
                    ):
                        mark_tradfi("Gate", c)
        except Exception as exc:
            logger.debug("[TradFi] Gate metadata skip: %s", exc)

    await asyncio.gather(
        fetch_bitget(),
        fetch_binance_like("Binance", "https://fapi.binance.com/fapi/v1/exchangeInfo"),
        fetch_binance_like("Aster", "https://fapi.asterdex.com/fapi/v1/exchangeInfo"),
        fetch_bybit(),
        fetch_okx(),
        fetch_gate(),
        return_exceptions=True,
    )

    if new_pairs or new_bases:
        _dynamic_tradfi_pairs.update(new_pairs)
        _dynamic_tradfi_bases.update(new_bases)
        logger.info(
            "[TradFi] Авто-фильтр обновлён: %s контрактов (%s базовых тикеров) исключено.",
            len(_dynamic_tradfi_pairs) // 2,
            len(_dynamic_tradfi_bases),
        )


def normalize_robot_config(raw: Any, fallback_min_total: Any = None) -> Dict[str, Any]:
    cfg = dict(DEFAULT_ROBOT_CONFIG)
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

    if fallback_min_total is not None and "min_total_usd" not in data:
        fb = _safe_float(fallback_min_total, DEFAULT_MIN_ROBOT_USD)
        if fb > 0:
            data["min_total_usd"] = fb

    cfg["window_sec"] = round(min(120.0, max(5.0, _safe_float(data.get("window_sec"), cfg["window_sec"]))), 1)
    cfg["min_print_usd"] = round(max(50.0, _safe_float(data.get("min_print_usd"), cfg["min_print_usd"])), 2)
    max_p = max(0.0, _safe_float(data.get("max_print_usd"), cfg["max_print_usd"]))
    if max_p > 0.0 and max_p < cfg["min_print_usd"]:
        max_p = cfg["min_print_usd"]
    cfg["max_print_usd"] = round(max_p, 2)

    cfg["min_total_usd"] = round(max(2000.0, _safe_float(data.get("min_total_usd"), cfg["min_total_usd"])), 2)
    cfg["min_prints"] = max(3, min(100, _safe_int(data.get("min_prints"), cfg["min_prints"])))

    min_i = round(min(60.0, max(0.05, _safe_float(data.get("min_interval_sec"), cfg["min_interval_sec"]))), 2)
    max_i = round(min(120.0, max(0.3, _safe_float(data.get("max_interval_sec"), cfg["max_interval_sec"]))), 2)
    if max_i < min_i:
        max_i = min_i
    cfg["min_interval_sec"] = min_i
    cfg["max_interval_sec"] = max_i

    cfg["min_dominance"] = round(min(99.0, max(55.0, _safe_float(data.get("min_dominance"), cfg["min_dominance"]))), 1)
    cfg["min_vol24h"] = round(max(0.0, _safe_float(data.get("min_vol24h"), cfg["min_vol24h"])), 2)
    cfg["cooldown_sec"] = round(min(3600.0, max(30.0, _safe_float(data.get("cooldown_sec"), cfg["cooldown_sec"]))), 1)

    side_mode = str(data.get("side_mode") or cfg["side_mode"]).strip().upper()
    cfg["side_mode"] = side_mode if side_mode in ("BOTH", "BUY", "SELL") else "BOTH"
    cfg["strict_pattern"] = bool(data.get("strict_pattern", cfg["strict_pattern"]))

    cfg["fdr_alpha"] = round(min(0.20, max(0.005, _safe_float(data.get("fdr_alpha"), cfg["fdr_alpha"]))), 4)
    cfg["min_anomaly_score"] = round(min(10.0, max(2.5, _safe_float(data.get("min_anomaly_score"), cfg["min_anomaly_score"]))), 2)
    cfg["min_confirmations"] = max(2, min(5, _safe_int(data.get("min_confirmations"), cfg["min_confirmations"])))

    raw_ex = data.get("exchanges")
    if isinstance(raw_ex, list):
        valid_ex = [str(e) for e in raw_ex if str(e) in ALL_ROBOT_EXCHANGES]
        cfg["exchanges"] = valid_ex if valid_ex else list(ALL_ROBOT_EXCHANGES)
    else:
        cfg["exchanges"] = list(ALL_ROBOT_EXCHANGES)

    return cfg


def robot_matches_user_config(
    exchange: str,
    side: str,
    total_usd: float,
    prints_count: int,
    avg_print_usd: float,
    avg_interval_sec: float,
    dominance_pct: float,
    volume_24h_usd: float,
    cfg: Dict[str, Any],
    event_status: str = "CONFIRMED",
) -> bool:
    """
    Проверяет соответствие подтверждённого алгоритмического события фильтрам пользователя.
    Для TERMINATED / ACCELERATING обновлений уже подтверждённого события пропускает жёсткие
    пороговые проверки, чтобы жизненный цикл события не обрывался.
    """
    if exchange not in cfg.get("exchanges", ALL_ROBOT_EXCHANGES):
        return False
    side_mode = cfg.get("side_mode", "BOTH")
    if side_mode == "BUY" and side != "BUY":
        return False
    if side_mode == "SELL" and side != "SELL":
        return False
    if event_status in ("ACCELERATING", "TERMINATED"):
        return True
    if volume_24h_usd > 0.0 and volume_24h_usd < float(cfg.get("min_vol24h", 250000.0)):
        return False
    return True


# ==================== ДВИЖОК АЛГОРИТМИЧЕСКИХ ПОКУПАТЕЛЕЙ / ПРОДАВЦОВ ====================

class RobotEngine:
    """
    Обёртка над AlgoDetectionCore с поддержкой:
    - Независимых потоков (exchange, market_type, symbol)
    - Shadow Mode (запись всех детекций в JSONL без внешней отправки в Discord)
    - Обратной совместимости с uptick_detector.py и Mini App
    """

    def __init__(
        self,
        on_robot: Callable[[RobotEvent], Any],
        shadow_mode: Optional[bool] = None,
        shadow_log_path: Optional[str] = None,
        min_baseline_blocks: int = 18,
    ) -> None:
        self.on_robot = on_robot
        self.config: Dict[str, Any] = dict(DEFAULT_ROBOT_CONFIG)
        self.shadow_mode: bool = _is_shadow_mode_enabled() if shadow_mode is None else bool(shadow_mode)
        self.shadow_log_path: str = shadow_log_path or os.getenv(
            "ROBOT_SHADOW_LOG_PATH",
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "shadow_detections.jsonl"),
        )
        self.core = AlgoDetectionCore(
            fdr_alpha=float(self.config["fdr_alpha"]),
            min_confirmations=int(self.config["min_confirmations"]),
            min_anomaly_score=float(self.config["min_anomaly_score"]),
            default_cooldown_sec=float(self.config["cooldown_sec"]),
            min_baseline_blocks=min_baseline_blocks,
            min_aggr_vol_60s_usd=max(60_000.0, float(self.config["min_total_usd"])),
        )
        # (exchange, market_type, symbol) -> (RobotSide, ts, total_usd, prints_count, avg_interval, avg_print, dominance, vol24h)
        self._active: Dict[Tuple[str, str, str], Tuple[RobotSide, float, float, int, float, float, float, float]] = {}

        logger.info(
            "[RobotEngine] Инициализирован AlgoDetectionCore | SHADOW_MODE=%s | FDR<=%s | score>=%s | pillars>=%s",
            "ON" if self.shadow_mode else "OFF",
            self.core.fdr_alpha,
            self.core.min_anomaly_score,
            self.core.min_confirmations,
        )

    def update_config(self, cfg: Dict[str, Any]) -> None:
        self.config = normalize_robot_config(cfg)
        self.core.fdr_alpha = float(self.config["fdr_alpha"])
        self.core.min_anomaly_score = float(self.config["min_anomaly_score"])
        self.core.min_confirmations = int(self.config["min_confirmations"])
        self.core.default_cooldown_sec = float(self.config["cooldown_sec"])
        self.core.min_aggr_vol_60s_usd = max(60_000.0, float(self.config["min_total_usd"]))
        logger.info(
            "[RobotEngine] Конфиг обновлён: биржи=%s, режим=%s, FDR<=%s, score>=%s, кд=%ss, shadow=%s",
            len(self.config["exchanges"]),
            self.config["side_mode"],
            self.core.fdr_alpha,
            self.core.min_anomaly_score,
            self.core.default_cooldown_sec,
            self.shadow_mode,
        )

    @staticmethod
    def _output_to_event(out: DetectionOutput) -> RobotEvent:
        side = RobotSide.BUY if out.direction == "BUYER" else RobotSide.SELL
        return RobotEvent(
            exchange=out.exchange,
            symbol=out.symbol,
            side=side,
            price=out.price,
            total_usd=out.estimated_aggressive_volume_usd,
            prints_count=out.number_of_executions,
            avg_print_usd=out.average_execution_size_usd,
            avg_interval_sec=out.avg_interval_sec,
            dominance_pct=out.dominance_pct,
            volume_24h_usd=out.volume_24h_usd,
            timestamp_utc=out.timestamp_utc,
            window_sec=out.window_sec,
            market_type=out.market_type,
            event_id=out.event_id,
            activation_time_utc=out.activation_time_utc,
            activity_duration_sec=out.activity_duration_sec,
            execution_frequency_per_min=out.execution_frequency_per_min,
            delta_usd=out.delta_usd,
            volume_acceleration=out.volume_acceleration,
            statistical_anomaly_score=out.statistical_anomaly_score,
            price_impact_pct=out.price_impact_pct,
            absorption_status=out.absorption_status,
            independent_confirmations=out.independent_confirmations,
            confidence=out.confidence,
            fdr_q_value=out.fdr_q_value,
            event_status=out.event_status,
            explanation=out.explanation,
        )

    def _record_shadow_detection(self, ev: RobotEvent, ts_sec: float) -> None:
        record = {
            "logged_at_ts": round(ts_sec, 3),
            "exchange": ev.exchange,
            "market_type": ev.market_type,
            "pair": ev.symbol,
            "direction": "BUYER" if ev.side == RobotSide.BUY else "SELLER",
            "event_id": ev.event_id,
            "activation_time": ev.activation_time_utc,
            "activity_duration_sec": ev.activity_duration_sec,
            "estimated_aggressive_volume_usd": ev.total_usd,
            "number_of_executions": ev.prints_count,
            "average_execution_size_usd": ev.avg_print_usd,
            "execution_frequency_per_min": ev.execution_frequency_per_min,
            "delta_usd": ev.delta_usd,
            "volume_acceleration": ev.volume_acceleration,
            "statistical_anomaly_score": ev.statistical_anomaly_score,
            "price_impact_pct": ev.price_impact_pct,
            "absorption_status": ev.absorption_status,
            "independent_confirmations": ev.independent_confirmations,
            "confidence": ev.confidence,
            "fdr_q_value": ev.fdr_q_value,
            "event_status": ev.event_status,
            "price": ev.price,
            "volume_24h_usd": ev.volume_24h_usd,
            "explanation": ev.explanation,
        }
        try:
            with open(self.shadow_log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as exc:
            logger.debug("[ShadowMode] Ошибка записи shadow log: %s", exc)

    async def _emit_output(self, out: DetectionOutput, now: float) -> None:
        ev = self._output_to_event(out)
        side_mode = self.config.get("side_mode", "BOTH")
        if side_mode == "BUY" and ev.side != RobotSide.BUY:
            return
        if side_mode == "SELL" and ev.side != RobotSide.SELL:
            return

        key = (ev.exchange, ev.market_type, ev.symbol)
        if ev.event_status == "TERMINATED":
            self._active.pop(key, None)
        else:
            self._active[key] = (
                ev.side,
                now,
                ev.total_usd,
                ev.prints_count,
                ev.avg_interval_sec,
                ev.avg_print_usd,
                ev.dominance_pct,
                ev.volume_24h_usd,
            )

        self._record_shadow_detection(ev, now)

        if self.shadow_mode:
            logger.info(
                "[SHADOW %s] %s %s %s | %s | ID=%s | Vol=$%s | Score=%s | q=%s | Conf=%s",
                ev.event_status,
                ev.exchange,
                ev.market_type,
                ev.symbol,
                "CONFIRMED BUYER" if ev.side == RobotSide.BUY else "CONFIRMED SELLER",
                ev.event_id,
                f"{ev.total_usd:,.0f}",
                ev.statistical_anomaly_score,
                ev.fdr_q_value,
                ev.confidence,
            )
            return

        await self.on_robot(ev)

    async def process_trade(
        self,
        exchange: str,
        symbol: str,
        is_buy: bool,
        price: float,
        qty_usd: float,
        ts_sec: float,
        volume_24h_usd: float,
        qty_base: float = 0.0,
        market_type: str = "FUTURES",
        trade_id: str = "",
        now_override: Optional[float] = None,
    ) -> Optional[RobotEvent]:
        if price <= 0.0 or qty_usd <= 0.0 or is_robot_blacklisted_symbol(symbol, exchange):
            return None

        cfg = self.config
        if exchange not in cfg["exchanges"]:
            return None

        mk = "SPOT" if str(market_type).upper() == "SPOT" else "FUTURES"
        # Enforce Section 1 exchange/market boundaries
        if exchange in SPOT_ONLY_EXCHANGES and mk != "SPOT":
            return None

        now = time.time() if now_override is None else float(now_override)
        base_qty = qty_base if qty_base > 0.0 else (qty_usd / price)

        st = self.core.get_or_create(exchange, mk, symbol)
        accepted = st.ingest_trade(
            is_buy=is_buy,
            price=price,
            qty_usd=qty_usd,
            qty_base=base_qty,
            ts_sec=ts_sec,
            now_sec=now,
            volume_24h_usd=volume_24h_usd,
            trade_id=trade_id,
        )
        if not accepted:
            return None

        out = self.core.evaluate_instrument(
            st=st,
            now=now,
            min_vol24h=float(cfg.get("min_vol24h", 250000.0)),
            cooldown_sec=float(cfg.get("cooldown_sec", 180.0)),
        )
        if out is None:
            return None

        await self._emit_output(out, now)
        return self._output_to_event(out)

    async def sweep_terminated(self, now_override: Optional[float] = None) -> List[RobotEvent]:
        now = time.time() if now_override is None else float(now_override)
        outs = self.core.sweep_terminated_events(
            now=now,
            cooldown_sec=float(self.config.get("cooldown_sec", 180.0)),
        )
        events: List[RobotEvent] = []
        for out in outs:
            await self._emit_output(out, now)
            events.append(self._output_to_event(out))
        return events

    def get_active_robots(self) -> List[Tuple[str, str, RobotSide, float, int, float, float, float, float]]:
        now = time.time()
        expired = [k for k, (_, ts, _, _, _, _, _, _) in self._active.items() if now - ts > 90.0]
        for k in expired:
            self._active.pop(k, None)
        return [
            (ex, sym, side, usd, cnt, avg_int, avg_print, dom, vol)
            for (ex, _mk, sym), (side, _, usd, cnt, avg_int, avg_print, dom, vol) in self._active.items()
        ]


# ==================== WEBSOCKET-СКАНЕРЫ (11 НЕЗАВИСИМЫХ ПОТОКОВ) ====================

async def _tradfi_refresher_loop(session: aiohttp.ClientSession) -> None:
    while True:
        await asyncio.sleep(1800)
        try:
            await refresh_tradfi_metadata(session)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[TradFi] Ошибка фонового обновления: %s", exc)


async def _event_lifecycle_loop(rob_eng: RobotEngine) -> None:
    """Каждые 5 секунд проверяет завершение активных алгоритмических событий."""
    while True:
        await asyncio.sleep(5.0)
        try:
            await rob_eng.sweep_terminated()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("[RobotEngine] Ошибка sweeper: %s", exc)


async def _binance_style_robot_ws(
    session: aiohttp.ClientSession,
    exchange_name: str,
    market_type: str,
    ticker_url: str,
    ws_base: str,
    rob_eng: RobotEngine,
    max_pairs: int = 50,
) -> None:
    """
    WebSocket-лента aggTrade для Binance Spot, Aster Spot и Aster Futures.
    m=True означает, что покупатель был мейкером => агрессор ПРОДАВЕЦ (is_buy = not m).
    """
    tag = f"{exchange_name} {market_type}"
    while True:
        try:
            async with session.get(ticker_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    await asyncio.sleep(15)
                    continue
                tickers = await resp.json()

            vols: Dict[str, float] = {}
            for it in tickers if isinstance(tickers, list) else []:
                sym = str(it.get("symbol") or "")
                if not sym.endswith("USDT") or is_robot_blacklisted_symbol(sym, exchange_name):
                    continue
                v = _safe_float(it.get("quoteVolume"))
                if v >= 150_000:
                    vols[sym] = v

            top_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:max_pairs]
            if not top_syms:
                await asyncio.sleep(20)
                continue

            streams = "/".join(f"{s.lower()}@aggTrade" for s in top_syms)
            ws_url = f"{ws_base}/stream?streams={streams}"
            started = time.time()

            async with session.ws_connect(ws_url, heartbeat=20, timeout=15, compress=0) as ws:
                logger.info("[%s Robot WS] Подписан на %s пар", tag, len(top_syms))
                async for msg in ws:
                    if time.time() - started > 1800:
                        break
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        continue
                    payload = _fast_loads(msg.data)
                    d = payload.get("data")
                    if not isinstance(d, dict):
                        continue
                    sym = d.get("s") or ""
                    px = _safe_float(d.get("p"))
                    qty = _safe_float(d.get("q"))
                    if not sym or px <= 0.0 or qty <= 0.0:
                        continue
                    is_buy = not bool(d.get("m"))
                    ts_sec = _safe_float(d.get("T"), time.time() * 1000.0) / 1000.0
                    tid = str(d.get("a") or d.get("t") or "")
                    await rob_eng.process_trade(
                        exchange=exchange_name,
                        symbol=sym,
                        is_buy=is_buy,
                        price=px,
                        qty_usd=px * qty,
                        ts_sec=ts_sec,
                        volume_24h_usd=vols.get(sym, 0.0),
                        qty_base=qty,
                        market_type=market_type,
                        trade_id=tid,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[%s Robot WS] Переподключение через 8с: %s", tag, exc)
            await asyncio.sleep(8)


async def bybit_spot_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок publicTrade для Bybit SPOT ONLY."""
    while True:
        try:
            async with session.get(
                "https://api.bybit.com/v5/market/tickers?category=spot",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                data = await resp.json()

            vols: Dict[str, float] = {}
            for it in (data.get("result") or {}).get("list") or []:
                sym = str(it.get("symbol") or "")
                if not sym.endswith("USDT") or is_robot_blacklisted_symbol(sym, "Bybit"):
                    continue
                v = _safe_float(it.get("turnover24h"))
                if v >= 150_000:
                    vols[sym] = v

            top_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:50]
            if not top_syms:
                await asyncio.sleep(15)
                continue

            started = time.time()
            async with session.ws_connect("wss://stream.bybit.com/v5/public/spot", heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_syms), 10):
                    args = [f"publicTrade.{s}" for s in top_syms[i : i + 10]]
                    await ws.send_json({"op": "subscribe", "args": args})
                logger.info("[Bybit SPOT Robot WS] Подписан на %s пар", len(top_syms))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send_json({"op": "ping"})
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = _fast_loads(msg.data)
                        if not str(payload.get("topic") or "").startswith("publicTrade."):
                            continue
                        for tr in payload.get("data") or []:
                            sym = tr.get("s") or ""
                            px = _safe_float(tr.get("p"))
                            qty = _safe_float(tr.get("v"))
                            if not sym or px <= 0.0 or qty <= 0.0:
                                continue
                            is_buy = str(tr.get("S") or "").lower() == "buy"
                            ts_sec = _safe_float(tr.get("T"), time.time() * 1000.0) / 1000.0
                            tid = str(tr.get("i") or "")
                            await rob_eng.process_trade(
                                exchange="Bybit",
                                symbol=sym,
                                is_buy=is_buy,
                                price=px,
                                qty_usd=px * qty,
                                ts_sec=ts_sec,
                                volume_24h_usd=vols.get(sym, 0.0),
                                qty_base=qty,
                                market_type="SPOT",
                                trade_id=tid,
                            )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Bybit SPOT Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def okx_spot_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок trades для OKX SPOT ONLY."""
    while True:
        try:
            async with session.get(
                "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                tk_data = await resp.json()

            vols: Dict[str, float] = {}
            for it in tk_data.get("data") or []:
                iid = str(it.get("instId") or "")
                if not iid.endswith("-USDT") or is_robot_blacklisted_symbol(iid, "OKX"):
                    continue
                v = _safe_float(it.get("volCcy24h"))
                if v >= 150_000:
                    vols[iid] = v

            top_ids = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:45]
            if not top_ids:
                await asyncio.sleep(15)
                continue

            started = time.time()
            async with session.ws_connect("wss://ws.okx.com:8443/ws/v5/public", heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_ids), 20):
                    args = [{"channel": "trades", "instId": iid} for iid in top_ids[i : i + 20]]
                    await ws.send_json({"op": "subscribe", "args": args})
                logger.info("[OKX SPOT Robot WS] Подписан на %s пар", len(top_ids))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send_str("ping")
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        if msg.data == "pong":
                            continue
                        payload = _fast_loads(msg.data)
                        if (payload.get("arg") or {}).get("channel") != "trades":
                            continue
                        for tr in payload.get("data") or []:
                            iid = tr.get("instId") or ""
                            px = _safe_float(tr.get("px"))
                            sz = _safe_float(tr.get("sz"))
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            is_buy = str(tr.get("side") or "").lower() == "buy"
                            ts_sec = _safe_float(tr.get("ts"), time.time() * 1000.0) / 1000.0
                            tid = str(tr.get("tradeId") or "")
                            sym_clean = iid.replace("-USDT", "USDT")
                            await rob_eng.process_trade(
                                exchange="OKX",
                                symbol=sym_clean,
                                is_buy=is_buy,
                                price=px,
                                qty_usd=px * sz,
                                ts_sec=ts_sec,
                                volume_24h_usd=vols.get(iid, 0.0),
                                qty_base=sz,
                                market_type="SPOT",
                                trade_id=tid,
                            )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[OKX SPOT Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def bitget_robot_ws(
    session: aiohttp.ClientSession,
    rob_eng: RobotEngine,
    market_type: str = "FUTURES",
) -> None:
    """WebSocket-лента сделок trade для Bitget (SPOT или USDT-FUTURES)."""
    is_spot = market_type.upper() == "SPOT"
    inst_type = "SPOT" if is_spot else "USDT-FUTURES"
    ticker_url = (
        "https://api.bitget.com/api/v2/spot/market/tickers"
        if is_spot
        else "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"
    )
    tag = f"Bitget {market_type.upper()}"

    while True:
        try:
            async with session.get(ticker_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                data = await resp.json()

            vols: Dict[str, float] = {}
            for it in data.get("data") or []:
                sym = str(it.get("symbol") or "")
                if not sym.endswith("USDT") or is_robot_blacklisted_symbol(sym, "Bitget"):
                    continue
                v = _safe_float(it.get("usdtVolume") or it.get("quoteVolume"))
                if v >= 150_000:
                    vols[sym] = v

            top_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:40]
            if not top_syms:
                await asyncio.sleep(15)
                continue

            started = time.time()
            async with session.ws_connect("wss://ws.bitget.com/v2/ws/public", heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_syms), 20):
                    args = [
                        {"instType": inst_type, "channel": "trade", "instId": s}
                        for s in top_syms[i : i + 20]
                    ]
                    await ws.send_json({"op": "subscribe", "args": args})
                logger.info("[%s Robot WS] Подписан на %s пар", tag, len(top_syms))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(25)
                        try:
                            await ws.send_str("ping")
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        if msg.data == "pong":
                            continue
                        payload = _fast_loads(msg.data)
                        arg = payload.get("arg") or {}
                        if arg.get("channel") != "trade" or payload.get("action") != "update":
                            continue
                        sym = str(arg.get("instId") or "")
                        if not sym:
                            continue
                        for tr in payload.get("data") or []:
                            px = _safe_float(tr.get("price"))
                            sz = _safe_float(tr.get("size"))
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            is_buy = str(tr.get("side") or "").lower() == "buy"
                            ts_sec = _safe_float(tr.get("ts"), time.time() * 1000.0) / 1000.0
                            tid = str(tr.get("tradeId") or "")
                            await rob_eng.process_trade(
                                exchange="Bitget",
                                symbol=sym,
                                is_buy=is_buy,
                                price=px,
                                qty_usd=px * sz,
                                ts_sec=ts_sec,
                                volume_24h_usd=vols.get(sym, 0.0),
                                qty_base=sz,
                                market_type="SPOT" if is_spot else "FUTURES",
                                trade_id=tid,
                            )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[%s Robot WS] Переподключение через 6с: %s", tag, exc)
            await asyncio.sleep(6)


async def gate_spot_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок spot.trades для Gate.io SPOT."""
    while True:
        try:
            async with session.get(
                "https://api.gateio.ws/api/v4/spot/tickers",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                tk_data = await resp.json()

            vols: Dict[str, float] = {}
            if isinstance(tk_data, list):
                for it in tk_data:
                    cp = str(it.get("currency_pair") or "")
                    if not cp.endswith("_USDT") or is_robot_blacklisted_symbol(cp, "Gate"):
                        continue
                    v = _safe_float(it.get("quote_volume"))
                    if v >= 150_000:
                        vols[cp] = v

            top_pairs = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:40]
            if not top_pairs:
                await asyncio.sleep(15)
                continue

            started = time.time()
            async with session.ws_connect("wss://api.gateio.ws/ws/v4/", heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_pairs), 20):
                    await ws.send_json(
                        {
                            "time": int(time.time()),
                            "channel": "spot.trades",
                            "event": "subscribe",
                            "payload": top_pairs[i : i + 20],
                        }
                    )
                logger.info("[Gate SPOT Robot WS] Подписан на %s пар", len(top_pairs))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send_json({"time": int(time.time()), "channel": "spot.ping"})
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = _fast_loads(msg.data)
                        if payload.get("channel") != "spot.trades" or payload.get("event") != "update":
                            continue
                        tr = payload.get("result")
                        items = tr if isinstance(tr, list) else ([tr] if isinstance(tr, dict) else [])
                        for it in items:
                            cp = str(it.get("currency_pair") or "")
                            px = _safe_float(it.get("price"))
                            amt = _safe_float(it.get("amount"))
                            if not cp or px <= 0.0 or amt <= 0.0:
                                continue
                            is_buy = str(it.get("side") or "").lower() == "buy"
                            ts_sec = _safe_float(it.get("create_time_ms"), time.time() * 1000.0) / 1000.0
                            tid = str(it.get("id") or "")
                            sym_clean = cp.replace("_USDT", "USDT")
                            await rob_eng.process_trade(
                                exchange="Gate",
                                symbol=sym_clean,
                                is_buy=is_buy,
                                price=px,
                                qty_usd=px * amt,
                                ts_sec=ts_sec,
                                volume_24h_usd=vols.get(cp, 0.0),
                                qty_base=amt,
                                market_type="SPOT",
                                trade_id=tid,
                            )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Gate SPOT Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def gate_futures_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок futures.trades для Gate.io USDT Perpetual."""
    while True:
        try:
            q_mults: Dict[str, float] = {}
            async with session.get(
                "https://api.gateio.ws/api/v4/futures/usdt/contracts",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                c_data = await resp.json()
            if isinstance(c_data, list):
                for it in c_data:
                    name = str(it.get("name") or "")
                    if name:
                        q_mults[name] = _safe_float(it.get("quanto_multiplier"), 1.0)

            async with session.get(
                "https://api.gateio.ws/api/v4/futures/usdt/tickers",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                tk_data = await resp.json()

            vols: Dict[str, float] = {}
            if isinstance(tk_data, list):
                for it in tk_data:
                    c = str(it.get("contract") or "")
                    if not c.endswith("_USDT") or is_robot_blacklisted_symbol(c, "Gate"):
                        continue
                    v = _safe_float(it.get("volume_24h_quote")) or _safe_float(it.get("volume_24h_settle"))
                    if v >= 150_000:
                        vols[c] = v

            top_contracts = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:40]
            if not top_contracts:
                await asyncio.sleep(15)
                continue

            started = time.time()
            async with session.ws_connect("wss://fx-ws.gateio.ws/v4/ws/usdt", heartbeat=20, timeout=15, compress=0) as ws:
                await ws.send_json(
                    {
                        "time": int(time.time()),
                        "channel": "futures.trades",
                        "event": "subscribe",
                        "payload": top_contracts,
                    }
                )
                logger.info("[Gate FUTURES Robot WS] Подписан на %s пар", len(top_contracts))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send_json({"time": int(time.time()), "channel": "futures.ping"})
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = _fast_loads(msg.data)
                        if payload.get("channel") != "futures.trades" or payload.get("event") != "update":
                            continue
                        for tr in payload.get("result") or []:
                            c = tr.get("contract") or ""
                            px = _safe_float(tr.get("price"))
                            size_raw = _safe_float(tr.get("size"))
                            if px <= 0.0 or size_raw == 0.0:
                                continue
                            is_buy = size_raw > 0.0
                            mult = q_mults.get(c, 1.0)
                            base_qty = abs(size_raw) * mult
                            qty_usd = base_qty * px
                            ts_sec = _safe_float(tr.get("create_time_ms"), time.time() * 1000.0) / 1000.0
                            tid = str(tr.get("id") or "")
                            sym_clean = c.replace("_USDT", "USDT")
                            await rob_eng.process_trade(
                                exchange="Gate",
                                symbol=sym_clean,
                                is_buy=is_buy,
                                price=px,
                                qty_usd=qty_usd,
                                ts_sec=ts_sec,
                                volume_24h_usd=vols.get(c, 0.0),
                                qty_base=base_qty,
                                market_type="FUTURES",
                                trade_id=tid,
                            )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Gate FUTURES Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def kucoin_spot_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок /market/match для KuCoin SPOT."""
    while True:
        try:
            async with session.get(
                "https://api.kucoin.com/api/v1/market/allTickers",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                tk_data = await resp.json()

            vols: Dict[str, float] = {}
            for it in ((tk_data or {}).get("data") or {}).get("ticker") or []:
                sym = str(it.get("symbol") or "")
                if not sym.endswith("-USDT") or is_robot_blacklisted_symbol(sym, "KuCoin"):
                    continue
                v = _safe_float(it.get("volValue"))
                if v >= 150_000:
                    vols[sym] = v

            top_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:60]
            if not top_syms:
                await asyncio.sleep(15)
                continue

            async with session.post(
                "https://api.kucoin.com/api/v1/bullet-public",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                b_data = await resp.json()

            b_res = (b_data or {}).get("data") or {}
            token = str(b_res.get("token") or "")
            servers = b_res.get("instanceServers") or []
            if not token or not servers:
                await asyncio.sleep(10)
                continue
            ws_url = f"{servers[0].get('endpoint')}?token={token}"

            started = time.time()
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_syms), 20):
                    chunk = ",".join(top_syms[i : i + 20])
                    await ws.send_json(
                        {"id": f"ks-{i}", "type": "subscribe", "topic": f"/market/match:{chunk}", "response": False}
                    )
                    await asyncio.sleep(0.1)
                logger.info("[KuCoin SPOT Robot WS] Подписан на %s пар", len(top_syms))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(18)
                        try:
                            await ws.send_json({"id": str(int(time.time())), "type": "ping"})
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = _fast_loads(msg.data)
                        if payload.get("type") != "message":
                            continue
                        d = payload.get("data")
                        if not isinstance(d, dict):
                            continue
                        raw_sym = str(d.get("symbol") or "")
                        px = _safe_float(d.get("price"))
                        sz = _safe_float(d.get("size"))
                        if not raw_sym or px <= 0.0 or sz <= 0.0:
                            continue
                        is_buy = str(d.get("side") or "").lower() == "buy"
                        # KuCoin match time is nanoseconds
                        t_raw = _safe_float(d.get("time"), 0.0)
                        if t_raw > 1e15:
                            ts_sec = t_raw / 1e9
                        elif t_raw > 1e12:
                            ts_sec = t_raw / 1e3
                        else:
                            ts_sec = time.time()
                        tid = str(d.get("tradeId") or d.get("sequence") or "")
                        sym_clean = raw_sym.replace("-USDT", "USDT")
                        await rob_eng.process_trade(
                            exchange="KuCoin",
                            symbol=sym_clean,
                            is_buy=is_buy,
                            price=px,
                            qty_usd=px * sz,
                            ts_sec=ts_sec,
                            volume_24h_usd=vols.get(raw_sym, 0.0),
                            qty_base=sz,
                            market_type="SPOT",
                            trade_id=tid,
                        )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[KuCoin SPOT Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def kucoin_futures_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """WebSocket-лента сделок /contractMarket/execution для KuCoin FUTURES."""
    while True:
        try:
            async with session.get(
                "https://api-futures.kucoin.com/api/v1/contracts/active",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                c_data = await resp.json()

            vols: Dict[str, float] = {}
            mults: Dict[str, float] = {}
            for it in (c_data or {}).get("data") or []:
                raw_sym = str(it.get("symbol") or "")
                if not raw_sym.endswith("USDTM"):
                    continue
                clean = raw_sym[:-1]
                if is_robot_blacklisted_symbol(clean, "KuCoin"):
                    continue
                v = _safe_float(it.get("turnoverOf24h"))
                if v >= 150_000:
                    vols[raw_sym] = v
                    mults[raw_sym] = _safe_float(it.get("multiplier"), 1.0)

            top_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:60]
            if not top_syms:
                await asyncio.sleep(15)
                continue

            async with session.post(
                "https://api-futures.kucoin.com/api/v1/bullet-public",
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    await asyncio.sleep(10)
                    continue
                b_data = await resp.json()

            b_res = (b_data or {}).get("data") or {}
            token = str(b_res.get("token") or "")
            servers = b_res.get("instanceServers") or []
            if not token or not servers:
                await asyncio.sleep(10)
                continue
            ws_url = f"{servers[0].get('endpoint')}?token={token}"

            started = time.time()
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15, compress=0) as ws:
                for i in range(0, len(top_syms), 20):
                    chunk = ",".join(top_syms[i : i + 20])
                    await ws.send_json(
                        {
                            "id": f"kf-{i}",
                            "type": "subscribe",
                            "topic": f"/contractMarket/execution:{chunk}",
                            "response": False,
                        }
                    )
                    await asyncio.sleep(0.1)
                logger.info("[KuCoin FUTURES Robot WS] Подписан на %s пар", len(top_syms))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(18)
                        try:
                            await ws.send_json({"id": str(int(time.time())), "type": "ping"})
                        except Exception:
                            break

                pt = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = _fast_loads(msg.data)
                        if payload.get("type") != "message":
                            continue
                        d = payload.get("data")
                        if not isinstance(d, dict):
                            continue
                        raw_sym = str(d.get("symbol") or "")
                        px = _safe_float(d.get("price"))
                        sz = _safe_float(d.get("size"))
                        if not raw_sym or px <= 0.0 or sz <= 0.0:
                            continue
                        is_buy = str(d.get("side") or "").lower() == "buy"
                        t_raw = _safe_float(d.get("ts"), 0.0)
                        if t_raw > 1e15:
                            ts_sec = t_raw / 1e9
                        elif t_raw > 1e12:
                            ts_sec = t_raw / 1e3
                        else:
                            ts_sec = time.time()
                        mult = mults.get(raw_sym, 1.0)
                        base_qty = sz * mult
                        qty_usd = base_qty * px
                        tid = str(d.get("tradeId") or d.get("sequence") or "")
                        sym_clean = raw_sym[:-1] if raw_sym.endswith("USDTM") else raw_sym
                        await rob_eng.process_trade(
                            exchange="KuCoin",
                            symbol=sym_clean,
                            is_buy=is_buy,
                            price=px,
                            qty_usd=qty_usd,
                            ts_sec=ts_sec,
                            volume_24h_usd=vols.get(raw_sym, 0.0),
                            qty_base=base_qty,
                            market_type="FUTURES",
                            trade_id=tid,
                        )
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[KuCoin FUTURES Robot WS] Переподключение через 6с: %s", exc)
            await asyncio.sleep(6)


async def binance_alpha_robot_ws(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> None:
    """
    WebSocket-лента сделок aggTrade для Binance Alpha (SPOT) через wss://nbstream.binance.com/w3w/wsa/stream.
    Подтягивает список токенов из alpha/all/token/list, сопоставляет ALPHA_xxxUSDT -> SYMBOLUSDT.
    """
    alpha_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "application/json",
    }
    while True:
        try:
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
            vols: Dict[str, float] = {}
            api_to_display: Dict[str, str] = {}
            for it in raw_tokens if isinstance(raw_tokens, list) else []:
                alpha_id = str(it.get("alphaId") or "").strip()
                base_sym = str(it.get("symbol") or "").upper().strip()
                if not alpha_id or not base_sym:
                    continue
                if bool(it.get("offline")) or bool(it.get("cexOffDisplay")):
                    continue
                display_sym = f"{base_sym}USDT" if not base_sym.endswith("USDT") else base_sym
                if is_robot_blacklisted_symbol(display_sym, "BinanceAlpha"):
                    continue
                v = _safe_float(it.get("volume24h") or it.get("quoteVolume24h") or it.get("turnover24h"))
                if v >= 150_000:
                    api_sym = f"{alpha_id}USDT".upper()
                    vols[api_sym] = v
                    api_to_display[api_sym] = display_sym

            top_api_syms = sorted(vols.keys(), key=lambda s: vols[s], reverse=True)[:60]
            if not top_api_syms:
                await asyncio.sleep(20)
                continue

            started = time.time()
            req_id = 1
            async with session.ws_connect(
                "wss://nbstream.binance.com/w3w/wsa/stream",
                headers=alpha_headers,
                heartbeat=20,
                timeout=15,
            ) as ws:
                for i in range(0, len(top_api_syms), 20):
                    params = [f"{s.lower()}@aggTrade" for s in top_api_syms[i : i + 20]]
                    await ws.send_json({"method": "SUBSCRIBE", "params": params, "id": req_id})
                    req_id += 1
                    await asyncio.sleep(0.12)
                logger.info("[BinanceAlpha SPOT Robot WS] Подписан на %s пар", len(top_api_syms))

                async for msg in ws:
                    if time.time() - started > 1800:
                        break
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        continue
                    payload = _fast_loads(msg.data)
                    d = payload.get("data") if isinstance(payload.get("data"), dict) else payload
                    if not isinstance(d, dict) or d.get("e") != "aggTrade":
                        continue
                    api_sym = str(d.get("s") or "").upper()
                    px = _safe_float(d.get("p"))
                    qty = _safe_float(d.get("q"))
                    if not api_sym or px <= 0.0 or qty <= 0.0:
                        continue
                    display_sym = api_to_display.get(api_sym, api_sym)
                    is_buy = not bool(d.get("m"))
                    ts_sec = _safe_float(d.get("T"), time.time() * 1000.0) / 1000.0
                    tid = str(d.get("a") or d.get("t") or "")
                    await rob_eng.process_trade(
                        exchange="BinanceAlpha",
                        symbol=display_sym,
                        is_buy=is_buy,
                        price=px,
                        qty_usd=px * qty,
                        ts_sec=ts_sec,
                        volume_24h_usd=vols.get(api_sym, 0.0),
                        qty_base=qty,
                        market_type="SPOT",
                        trade_id=tid,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[BinanceAlpha SPOT Robot WS] Переподключение через 8с: %s", exc)
            await asyncio.sleep(8)


def create_robot_tasks(session: aiohttp.ClientSession, rob_eng: RobotEngine) -> List[asyncio.Task[Any]]:
    """
    Запускает 11 независимых WebSocket-сканеров алгоритмических покупателей/продавцов:
    - SPOT ONLY: Binance, BinanceAlpha, Bybit, OKX, Bitget
    - SPOT AND FUTURES: Gate, Aster, KuCoin
    плюс фоновые задачи обновления TradFi-фильтра и завершения событий (TERMINATED).
    """
    return [
        asyncio.create_task(_tradfi_refresher_loop(session)),
        asyncio.create_task(_event_lifecycle_loop(rob_eng)),
        # SPOT ONLY
        asyncio.create_task(
            _binance_style_robot_ws(
                session,
                "Binance",
                "SPOT",
                "https://api.binance.com/api/v3/ticker/24hr",
                "wss://stream.binance.com:9443",
                rob_eng,
                max_pairs=80,
            )
        ),
        asyncio.create_task(binance_alpha_robot_ws(session, rob_eng)),
        asyncio.create_task(bybit_spot_robot_ws(session, rob_eng)),
        asyncio.create_task(okx_spot_robot_ws(session, rob_eng)),
        asyncio.create_task(bitget_robot_ws(session, rob_eng, market_type="SPOT")),
        # SPOT AND FUTURES
        asyncio.create_task(gate_spot_robot_ws(session, rob_eng)),
        asyncio.create_task(gate_futures_robot_ws(session, rob_eng)),
        asyncio.create_task(
            _binance_style_robot_ws(
                session,
                "Aster",
                "SPOT",
                "https://sapi.asterdex.com/api/v1/ticker/24hr",
                "wss://sstream.asterdex.com",
                rob_eng,
                max_pairs=60,
            )
        ),
        asyncio.create_task(
            _binance_style_robot_ws(
                session,
                "Aster",
                "FUTURES",
                "https://fapi.asterdex.com/fapi/v1/ticker/24hr",
                "wss://fstream.asterdex.com",
                rob_eng,
                max_pairs=65,
            )
        ),
        asyncio.create_task(kucoin_spot_robot_ws(session, rob_eng)),
        asyncio.create_task(kucoin_futures_robot_ws(session, rob_eng)),
    ]
