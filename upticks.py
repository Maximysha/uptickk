"""
Независимый модуль WebSocket-детектора «Аптиков» (Binance, Bybit, OKX, Aster).

Точная механика ценового коридора (планки биржи):
- Аптик фиксируется строго в момент, когда цена упирается в актуальную границу
  ценового коридора биржи (upper_limit / lower_limit; buyLmt / sellLmt) и
  рыночные заявки в эту сторону перестают исполняться:
    * LONG  — best_ask >= upper_limit (в пределах 0.03% / 1.5 тика), а best_bid прижат к границе.
    * SHORT — best_bid <= lower_limit (в пределах 0.03% / 1.5 тика), а best_ask прижат к границе.
- Перед отправкой КАЖДОГО алерта выполняется мгновенная параллельная REST-сверка
  актуальной границы коридора и реальной глубины стакана (топ-10 уровней у планки)
  прямо на бирже — это убирает и ложные срабатывания после вылета, и пустые
  касания без плотности (вроде $85).
- Акции, ETF, индексы, металлы и нефть/газ РАЗРЕШЕНЫ и подписываются в приоритете;
  блокируются только тяжеловесы крипто-рынка и стейблкоины.
"""

import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import aiohttp

logger = logging.getLogger("uptick_bot.upticks")

# ==================== КОНФИГ АПТИКОВ ====================

DEFAULT_MIN_VOLUME = 100_000.0
UPTICK_PREFILTER_PCT = 0.12       # Предварительный WS-порог близости к планке перед живой сверкой (%)
UPTICK_TOUCH_PCT = 0.06           # Точный допуск касания границы коридора на живой сверке (%)
UPTICK_MAX_SPREAD_PCT = 0.50      # Макс. спред (%) для мелкой стенки (< $1k)
UPTICK_WALL_1K_SPREAD_PCT = 1.25  # Допустимый спред (%), если у планки стоит стенка >= $1k (тонкие альты OKX/Gate)
UPTICK_WALL_WIDE_SPREAD_PCT = 2.5 # Допустимый спред (%), если прямо у планки стоит крупная стенка >= $5k
UPTICK_WALL_BAND_PCT = 0.25       # Зона подсчёта реальной плотности вокруг планки (±%)
UPTICK_BYPASS_VOL_WALL_USD = 10_000.0  # Стенка от $10k на подтверждённой планке обходит фильтр 24ч объёма
try:
    UPTICK_MIN_WALL_USD = max(0.0, float(os.getenv("UPTICK_MIN_WALL_USD") or 1_000.0))
except ValueError:
    UPTICK_MIN_WALL_USD = 1_000.0  # Мин. реальная плотность в стакане у планки ($)
UPTICK_COOLDOWN_SEC = 180.0       # 3 минуты между повторами аптика по монете
UPTICK_ACTIVE_TTL_SEC = 15.0      # Сколько секунд аптик считается активным в Лайве
ALL_UPTICK_EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "Gate", "KuCoin", "Aster"]

DEFAULT_UPTICK_EX_CFG: Dict[str, Dict[str, float]] = {
    ex: {"min_wall_usd": UPTICK_MIN_WALL_USD, "min_vol24h": DEFAULT_MIN_VOLUME}
    for ex in ALL_UPTICK_EXCHANGES
}

DEFAULT_UPTICK_CONFIG: Dict[str, Any] = {
    "exchanges": list(ALL_UPTICK_EXCHANGES),
    "side_mode": "BOTH",  # BOTH | LONG | SHORT
    "block_heavy": False,
    "touch_pct": UPTICK_TOUCH_PCT,
    "prefilter_pct": UPTICK_PREFILTER_PCT,
    "max_spread_pct": UPTICK_WALL_1K_SPREAD_PCT,
    "wall_band_pct": UPTICK_WALL_BAND_PCT,
    "min_wall_usd": UPTICK_MIN_WALL_USD,
    "cooldown_sec": UPTICK_COOLDOWN_SEC,
    "per_exchange": {ex: dict(v) for ex, v in DEFAULT_UPTICK_EX_CFG.items()},
}


def normalize_uptick_config(raw: Any, fallback_min_vol: Any = None) -> Dict[str, Any]:
    """Нормализует пользовательские настройки Аптиков (биржи, направление, допуски, пороги под каждую биржу)."""
    cfg: Dict[str, Any] = {
        "exchanges": list(ALL_UPTICK_EXCHANGES),
        "side_mode": "BOTH",
        "block_heavy": False,
        "touch_pct": UPTICK_TOUCH_PCT,
        "prefilter_pct": UPTICK_PREFILTER_PCT,
        "max_spread_pct": UPTICK_WALL_1K_SPREAD_PCT,
        "wall_band_pct": UPTICK_WALL_BAND_PCT,
        "min_wall_usd": UPTICK_MIN_WALL_USD,
        "cooldown_sec": UPTICK_COOLDOWN_SEC,
        "per_exchange": {ex: dict(v) for ex, v in DEFAULT_UPTICK_EX_CFG.items()},
    }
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

    fb_vol = _safe_float(fallback_min_vol, DEFAULT_MIN_VOLUME) if fallback_min_vol is not None else DEFAULT_MIN_VOLUME
    if fb_vol > 0 and "per_exchange" not in data:
        for ex in ALL_UPTICK_EXCHANGES:
            cfg["per_exchange"][ex]["min_vol24h"] = round(fb_vol, 2)

    raw_ex = data.get("exchanges")
    if isinstance(raw_ex, list):
        valid_ex = [str(e) for e in raw_ex if str(e) in ALL_UPTICK_EXCHANGES]
        cfg["exchanges"] = valid_ex if valid_ex else list(ALL_UPTICK_EXCHANGES)

    sm = str(data.get("side_mode") or "BOTH").strip().upper()
    cfg["side_mode"] = sm if sm in ("BOTH", "LONG", "SHORT") else "BOTH"
    cfg["block_heavy"] = bool(data.get("block_heavy", False))
    cfg["touch_pct"] = round(min(2.0, max(0.01, _safe_float(data.get("touch_pct"), UPTICK_TOUCH_PCT))), 3)
    cfg["prefilter_pct"] = round(min(3.0, max(0.02, _safe_float(data.get("prefilter_pct"), UPTICK_PREFILTER_PCT))), 3)
    cfg["max_spread_pct"] = round(min(10.0, max(0.05, _safe_float(data.get("max_spread_pct"), UPTICK_WALL_1K_SPREAD_PCT))), 2)
    cfg["wall_band_pct"] = round(min(3.0, max(0.05, _safe_float(data.get("wall_band_pct"), UPTICK_WALL_BAND_PCT))), 2)
    cfg["min_wall_usd"] = round(max(0.0, _safe_float(data.get("min_wall_usd"), UPTICK_MIN_WALL_USD)), 2)
    cfg["cooldown_sec"] = round(min(3600.0, max(10.0, _safe_float(data.get("cooldown_sec"), UPTICK_COOLDOWN_SEC))), 1)

    raw_pe = data.get("per_exchange")
    if isinstance(raw_pe, dict):
        for ex in ALL_UPTICK_EXCHANGES:
            if isinstance(raw_pe.get(ex), dict):
                w = max(0.0, _safe_float(raw_pe[ex].get("min_wall_usd"), cfg["min_wall_usd"]))
                v = max(0.0, _safe_float(raw_pe[ex].get("min_vol24h"), DEFAULT_MIN_VOLUME))
                cfg["per_exchange"][ex] = {"min_wall_usd": round(w, 2), "min_vol24h": round(v, 2)}

    return cfg


def uptick_matches_user_config(
    exchange: str,
    side: str,
    wall_usd: float,
    volume_24h_usd: float,
    cfg: Dict[str, Any],
) -> bool:
    """Проверяет, проходит ли аптик пользовательские фильтры для конкретной биржи."""
    if exchange not in cfg.get("exchanges", ALL_UPTICK_EXCHANGES):
        return False
    sm = cfg.get("side_mode", "BOTH")
    if sm == "LONG" and side != "LONG":
        return False
    if sm == "SHORT" and side != "SHORT":
        return False
    pe = (cfg.get("per_exchange") or {}).get(exchange) or {}
    min_wall = _safe_float(pe.get("min_wall_usd"), UPTICK_MIN_WALL_USD)
    min_vol = _safe_float(pe.get("min_vol24h"), DEFAULT_MIN_VOLUME)
    if wall_usd < min_wall:
        return False
    if wall_usd < UPTICK_BYPASS_VOL_WALL_USD and volume_24h_usd < min_vol:
        return False
    return True

# Явно разрешённые для Аптиков активы: металлы, нефть/газ/сырьё, акции, ETF и индексы
UPTICK_TRADFI_ALLOWED: Set[str] = {
    # Металлы
    "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "GOLD", "SILVER", "COPPER",
    "PLATINUM", "PALLADIUM", "XCU", "XAL", "XNI", "XZN", "SLV", "GLD", "IAU",
    "GDX", "GDXJ", "PPLT", "PALL", "CPER", "HG", "GC", "SI",
    # Нефть, газ и сырьё
    "CL", "BZ", "USOIL", "UKOIL", "WTI", "BRENT", "CRUDE", "OIL", "USO", "BNO",
    "NG", "NATGAS", "NGAS", "UNG", "BOIL", "KOLD", "GAS", "CORN", "WHEAT",
    "SOYB", "SUGAR", "COFFEE", "COCOA", "COTTON", "URANIUM", "URA", "XLE",
    # Индексы и ETF
    "SPY", "QQQ", "DIA", "IWM", "VOO", "VTI", "TQQQ", "SQQQ", "SOXL", "SOXS",
    "UPRO", "SPXU", "UVXY", "VIX", "TLT", "TMF", "HYG", "LQD", "EEM", "FXI",
    "KWEB", "ARKK", "XLF", "XLK", "XLV", "XLI", "XLP", "XLY", "XLU", "SMH",
    "US500", "SPX", "SPX500", "NAS100", "NDX", "USTEC", "US30", "DJI", "DJ30",
    "US2000", "RUT", "GER40", "DAX", "DE40", "UK100", "FTSE", "JP225", "NIKKEI",
    "HK50", "HSI", "FR40", "EU50", "CN50", "A50", "MAG7", "FAANG",
    # Популярные акции и токенизированные акции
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
    "ANET", "VRT", "VST", "CEG", "OKLO", "SMR", "IONQ", "RGTI", "QBTS",
    "RKLB", "ASTS", "LUNR", "HIMS", "TEM", "CVNA", "CAVA", "CMG", "DUOL", "SPCX",
}

_TRADFI_KEYWORDS = (
    "STOCK", "EQUITY", "EQUITIES", "RWA", "TRADFI", "TRADIFI", "METAL",
    "GOLD", "SILVER", "OIL", "COMMODIT", "ETF", "INDEX", "INDICES",
    "SHARE", "ENERGY", "PRECIOUS", "CRUDE", "GAS", "COPPER",
)

# Динамически пополняемый список TradFi-символов (акции/металлы/нефть) прямо из API бирж
_dynamic_uptick_tradfi: Set[str] = set()

# Черный список ДЛЯ АПТИКОВ: ТОЛЬКО тяжеловесы крипто-рынка, обёрнутые токены и стейблкоины.
# Акции, ETF, металлы и нефть/газ (XAU, XAG, CL, BZ, USOIL, TSLA, NVDA и т.д.) НЕ блокируются.
HEAVY_COINS_BLACKLIST: Set[str] = {
    # Тяжеловесы крипто-рынка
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
    # Обернутые и ликвид-стейкинг токены
    "WBTC", "WETH", "STETH", "WSTETH", "BNSOL", "CBETH", "WBETH", "MSOL",
    "JITOSOL", "EZETH", "WEETH", "CBBTC", "TBTC",
    # Стейблкоины и фиат
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDE", "USDS", "PYUSD",
    "EURC", "EURT", "EURI", "AEUR", "USD1", "RLUSD", "USDD", "USDP", "GUSD",
    "FRAX", "LUSD", "CRVUSD", "XUSD", "USDF", "USTC", "USDG", "USDY", "SUSDE",
    "EUR", "GBP", "TRY", "JPY", "AUD", "CHF", "CAD", "USD",
}


class UptickSide(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"


@dataclass
class UptickEvent:
    exchange: str
    symbol: str
    side: UptickSide
    price: float
    limit_price: float
    mark_price: float
    volume_24h_usd: float
    wall_usd: float
    timestamp_utc: str
    spread_pct: float = 0.0
    daily_count: int = 1
    step_count: int = 1


def _effective_spread_pct(wall_usd: float) -> float:
    if wall_usd >= 5_000.0:
        return UPTICK_WALL_WIDE_SPREAD_PCT
    if wall_usd >= 1_000.0:
        return UPTICK_WALL_1K_SPREAD_PCT
    return UPTICK_MAX_SPREAD_PCT


# ==================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ====================

def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def _has_tradfi_keyword(text: Any) -> bool:
    up = str(text or "").upper()
    if not up:
        return False
    return any(k in up for k in _TRADFI_KEYWORDS)


def extract_base_asset(symbol: str) -> str:
    """Извлекает базовый тикер из формата любой биржи (1000PEPEUSDT, WIF-USDT-SWAP, SUI_USDT -> PEPE, WIF, SUI)."""
    s = (symbol or "").upper().strip()
    if not s:
        return ""
    for sep in ("-USDT-SWAP", "-USDC-SWAP", "-USD-SWAP", "_USDT", "-USDT", "/USDT", "_USDC", "-USDC"):
        if s.endswith(sep):
            s = s[: -len(sep)]
            break
    else:
        for suf in ("USDT", "USDC", "BUSD", "PERP"):
            if s.endswith(suf) and len(s) > len(suf):
                s = s[: -len(suf)]
                break
    s = re.sub(r"^(1000000|100000|10000|1000|100|10|1M|K)(?=[A-Z])", "", s)
    s = re.sub(r"[^A-Z0-9.]", "", s)
    return s


def _register_tradfi_symbol(symbol: str) -> None:
    """Регистрирует TradFi-контракт (акции, ETF, металлы, нефть/газ) как гарантированно разрешённый в Аптиках."""
    raw = (symbol or "").upper().strip()
    if raw:
        _dynamic_uptick_tradfi.add(raw)
        clean_pair = raw.replace("-USDT-SWAP", "USDT").replace("-USDC-SWAP", "USDC")
        _dynamic_uptick_tradfi.add(clean_pair)
    base = extract_base_asset(raw)
    if base:
        _dynamic_uptick_tradfi.add(base)
        _dynamic_uptick_tradfi.add(base.replace(".", ""))


def is_tradfi_uptick_symbol(symbol: str) -> bool:
    """Проверяет, является ли инструмент акцией, ETF, индексом, металлом или нефтью/газом."""
    raw = (symbol or "").upper().strip()
    if not raw:
        return False
    if raw in _dynamic_uptick_tradfi:
        return True
    base = extract_base_asset(raw)
    if not base:
        return False
    clean = base.replace(".", "")
    if base in UPTICK_TRADFI_ALLOWED or clean in UPTICK_TRADFI_ALLOWED:
        return True
    if base in _dynamic_uptick_tradfi or clean in _dynamic_uptick_tradfi:
        return True
    if any(tok in clean for tok in ("XAU", "XAG", "XPT", "XPD", "OIL", "BRENT", "WTI", "GOLD", "SILVER", "NATGAS", "COPPER")):
        return True
    for suf in ("X", "ON"):
        if len(clean) >= len(suf) + 2 and clean.endswith(suf):
            if clean[: -len(suf)] in UPTICK_TRADFI_ALLOWED:
                return True
    return False


def is_heavy_uptick_symbol(symbol: str) -> bool:
    """Проверяет, относится ли монета к тяжёлым крипто-активам / стейблам (используется только если включён block_heavy)."""
    if is_tradfi_uptick_symbol(symbol):
        return False
    base = extract_base_asset(symbol)
    if not base:
        return True
    clean_dot = base.replace(".", "")
    return base in HEAVY_COINS_BLACKLIST or clean_dot in HEAVY_COINS_BLACKLIST


def is_blacklisted_symbol(symbol: str) -> bool:
    """
    Для Аптиков по умолчанию разблокированы ВСЕ монеты и инструменты.
    Не влияет на чёрные списки Роботов, Плотностей и Завалов.
    """
    return not bool((symbol or "").strip())


def _detect_corridor_hit(
    best_bid: float,
    best_ask: float,
    upper_limit: float,
    lower_limit: float,
    tick_size: float = 0.0,
    touch_pct: float = UPTICK_TOUCH_PCT,
    max_spread_pct: float = UPTICK_MAX_SPREAD_PCT,
) -> Optional[Tuple[UptickSide, float, float]]:
    """
    Проверяет строгое условие Аптика (упор цены в границу ценового коридора биржи,
    когда рыночные заявки в одну сторону не могут исполниться):
      - LONG  (верхняя граница): best_ask упёрся в upper_limit или выше него,
        и best_bid прижат к upper_limit (отсекает широкий пустой спред).
      - SHORT (нижняя граница): best_bid упёрся в lower_limit или ниже него,
        и best_ask прижат к lower_limit.
    Возвращает (side, limit_price, ref_price) или None.
    """
    if best_bid <= 0 or best_ask <= 0 or best_bid > best_ask:
        return None

    if upper_limit > 0:
        touch_tol = max(upper_limit * (touch_pct / 100.0), tick_size * 1.5)
        spread_tol = max(upper_limit * (max_spread_pct / 100.0), tick_size * 3.0)
        if best_ask >= (upper_limit - touch_tol) and best_bid >= (upper_limit - spread_tol):
            return UptickSide.LONG, upper_limit, best_bid

    if lower_limit > 0:
        touch_tol = max(lower_limit * (touch_pct / 100.0), tick_size * 1.5)
        spread_tol = max(lower_limit * (max_spread_pct / 100.0), tick_size * 3.0)
        if best_bid <= (lower_limit + touch_tol) and best_ask <= (lower_limit + spread_tol):
            return UptickSide.SHORT, lower_limit, best_ask

    return None


# ==================== ЖИВАЯ СВЕРКА ГРАНИЦЫ КОРИДОРА НА БИРЖЕ ====================

async def _fetch_json(session: aiohttp.ClientSession, url: str, timeout_sec: float = 1.5) -> Optional[Any]:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout_sec)) as resp:
            if resp.status != 200:
                return None
            return await resp.json()
    except Exception:
        return None


def _calc_corridor_wall_usd(
    bids: List[Any],
    asks: List[Any],
    limit_price: float,
    ct_val: float = 1.0,
    band_pct: float = UPTICK_WALL_BAND_PCT,
) -> float:
    """
    Считает реальную плотность в стакане вблизи границы ценового коридора (±band_pct от limit_price)
    по топ-10 уровням со стороны BID и ASK и возвращает максимальную из сторон в USD.
    """
    if limit_price <= 0:
        return 0.0
    max_dist = limit_price * (band_pct / 100.0)

    def _sum_side(levels: List[Any]) -> float:
        total = 0.0
        for lvl in levels[:10]:
            if not isinstance(lvl, (list, tuple)) or len(lvl) < 2:
                continue
            px = _safe_float(lvl[0])
            qty = _safe_float(lvl[1])
            if px <= 0 or qty <= 0:
                continue
            if abs(px - limit_price) <= max_dist:
                total += px * qty * ct_val
        return total

    return round(max(_sum_side(bids), _sum_side(asks)), 2)


async def verify_live_corridor(
    session: aiohttp.ClientSession,
    exchange: str,
    symbol: str,
    rest_base: str = "",
    up_mult: float = 0.0,
    dn_mult: float = 0.0,
    tick_size: float = 0.0,
    okx_inst_id: str = "",
    okx_ct_val: float = 1.0,
    fallback_vol24h: float = 0.0,
    ws_bid: float = 0.0,
    ws_ask: float = 0.0,
    ws_wall_usd: float = 0.0,
    prefetched_upper: float = 0.0,
    prefetched_lower: float = 0.0,
    prefetched_mark: float = 0.0,
) -> Optional[Tuple[UptickSide, float, float, float, float, float]]:
    """
    Ускоренная живая сверка прямо в момент касания:
    - Берёт АКТУАЛЬНУЮ границу коридора биржи (markPrice*mult или buyLmt/sellLmt).
    - Если свежий WebSocket-тик уже подтверждает плотность >= UPTICK_MIN_WALL_USD на 1-м уровне,
      пропускает лишние REST-запросы стакана/тикера (1 лёгкий запрос вместо 2–3).
    - Если на 1-м уровне плотности не хватает — параллельно запрашивает топ-10..15 уровней стакана.
    Возвращает (side, price, limit_price, mark_price, volume_24h_usd, wall_usd) или None.
    """
    live_bid = 0.0
    live_ask = 0.0
    live_bid_usd = 0.0
    live_ask_usd = 0.0
    live_mark = 0.0
    live_upper = 0.0
    live_lower = 0.0
    live_vol = fallback_vol24h
    bids: List[Any] = []
    asks: List[Any] = []
    ct_val_for_wall = 1.0
    need_depth = not (ws_bid > 0 and ws_ask > 0 and ws_wall_usd >= UPTICK_MIN_WALL_USD)

    if exchange in ("Binance", "Aster"):
        if not rest_base or up_mult <= 1.0 or not (0.0 < dn_mult < 1.0):
            return None
        prem_url = f"{rest_base}/fapi/v1/premiumIndex?symbol={symbol}"
        if need_depth:
            depth_url = f"{rest_base}/fapi/v1/depth?symbol={symbol}&limit=10"
            prem_data, depth_data = await asyncio.gather(
                _fetch_json(session, prem_url),
                _fetch_json(session, depth_url),
            )
            if not isinstance(prem_data, dict) or not isinstance(depth_data, dict):
                return None
            bids = depth_data.get("bids") or []
            asks = depth_data.get("asks") or []
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1])
            live_ask_usd = live_ask * _safe_float(asks[0][1])
        else:
            prem_data = await _fetch_json(session, prem_url)
            if not isinstance(prem_data, dict):
                return None
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd

        live_mark = _safe_float(prem_data.get("markPrice"))
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult

    elif exchange == "Bybit":
        lim_url = f"https://api.bybit.com/v5/market/price-limit?category=linear&symbol={symbol}"
        ob_url = f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={symbol}&limit=15"
        need_lim = not (prefetched_upper > 0 and prefetched_lower > 0)

        lim_data: Optional[Any] = None
        ob_data: Optional[Any] = None
        if need_lim and need_depth:
            lim_data, ob_data = await asyncio.gather(
                _fetch_json(session, lim_url),
                _fetch_json(session, ob_url),
            )
        elif need_lim:
            lim_data = await _fetch_json(session, lim_url)
        elif need_depth:
            ob_data = await _fetch_json(session, ob_url)

        if need_lim:
            if not isinstance(lim_data, dict):
                return None
            lim_res = lim_data.get("result") or {}
            live_upper = _safe_float(lim_res.get("buyLmt"))
            live_lower = _safe_float(lim_res.get("sellLmt"))
        else:
            live_upper = prefetched_upper
            live_lower = prefetched_lower

        if need_depth:
            if not isinstance(ob_data, dict):
                return None
            ob_res = ob_data.get("result") or {}
            bids = ob_res.get("b") or []
            asks = ob_res.get("a") or []
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1])
            live_ask_usd = live_ask * _safe_float(asks[0][1])
        else:
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd

        live_mark = prefetched_mark if prefetched_mark > 0 else ((live_bid + live_ask) / 2.0)

    elif exchange == "OKX":
        iid = okx_inst_id
        if not iid:
            if symbol.endswith("-SWAP"):
                iid = symbol
            elif symbol.endswith("USDT"):
                iid = f"{symbol[:-4]}-USDT-SWAP"
            elif symbol.endswith("USDC"):
                iid = f"{symbol[:-4]}-USDC-SWAP"
            else:
                iid = f"{symbol}-USDT-SWAP"
        lim_url = f"https://www.okx.com/api/v5/public/price-limit?instId={iid}"
        if need_depth:
            ob_url = f"https://www.okx.com/api/v5/market/books?instId={iid}&sz=10"
            lim_data, ob_data = await asyncio.gather(
                _fetch_json(session, lim_url),
                _fetch_json(session, ob_url),
            )
            if not isinstance(lim_data, dict) or not isinstance(ob_data, dict):
                return None
            ob_arr = ob_data.get("data") or []
            if not ob_arr:
                return None
            bids = ob_arr[0].get("bids") or []
            asks = ob_arr[0].get("asks") or []
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1]) * okx_ct_val
            live_ask_usd = live_ask * _safe_float(asks[0][1]) * okx_ct_val
        else:
            lim_data = await _fetch_json(session, lim_url)
            if not isinstance(lim_data, dict):
                return None
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd

        lim_arr = lim_data.get("data") or []
        if not lim_arr:
            return None
        lim = lim_arr[0]
        live_upper = _safe_float(lim.get("buyLmt"))
        live_lower = _safe_float(lim.get("sellLmt"))
        live_mark = prefetched_mark if prefetched_mark > 0 else ((live_bid + live_ask) / 2.0)
        ct_val_for_wall = okx_ct_val

    elif exchange == "Bitget":
        if up_mult <= 1.0 or not (0.0 < dn_mult < 1.0):
            return None
        tk_url = f"https://api.bitget.com/api/v2/mix/market/ticker?productType=USDT-FUTURES&symbol={symbol}"
        if need_depth:
            dp_url = f"https://api.bitget.com/api/v2/mix/market/merge-depth?productType=USDT-FUTURES&symbol={symbol}&limit=15"
            tk_data, dp_data = await asyncio.gather(
                _fetch_json(session, tk_url),
                _fetch_json(session, dp_url),
            )
            if not isinstance(tk_data, dict) or not isinstance(dp_data, dict):
                return None
            dp_res = dp_data.get("data") or {}
            bids = dp_res.get("bids") or []
            asks = dp_res.get("asks") or []
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1])
            live_ask_usd = live_ask * _safe_float(asks[0][1])
        else:
            tk_data = await _fetch_json(session, tk_url)
            if not isinstance(tk_data, dict):
                return None
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd

        tk_arr = tk_data.get("data") or []
        if not tk_arr or not isinstance(tk_arr[0], dict):
            return None
        live_mark = _safe_float(tk_arr[0].get("markPrice"), prefetched_mark)
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult

    elif exchange == "Gate":
        if up_mult <= 1.0 or not (0.0 < dn_mult < 1.0):
            return None
        contract = okx_inst_id or (symbol[:-4] + "_USDT" if symbol.endswith("USDT") else symbol)
        c_url = f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{contract}"
        if need_depth:
            ob_url = f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={contract}&limit=10"
            c_data, ob_data = await asyncio.gather(_fetch_json(session, c_url), _fetch_json(session, ob_url))
            if not isinstance(c_data, dict) or not isinstance(ob_data, dict):
                return None
            raw_b = ob_data.get("bids") or []
            raw_a = ob_data.get("asks") or []
            if not raw_b or not raw_a:
                return None
            bids = [[lvl.get("p"), lvl.get("s")] for lvl in raw_b if isinstance(lvl, dict)]
            asks = [[lvl.get("p"), lvl.get("s")] for lvl in raw_a if isinstance(lvl, dict)]
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1]) * okx_ct_val
            live_ask_usd = live_ask * _safe_float(asks[0][1]) * okx_ct_val
        else:
            c_data = await _fetch_json(session, c_url)
            if not isinstance(c_data, dict):
                return None
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd
        live_mark = _safe_float(c_data.get("mark_price"), prefetched_mark)
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult
        ct_val_for_wall = okx_ct_val

    elif exchange == "KuCoin":
        if up_mult <= 1.0 or not (0.0 < dn_mult < 1.0):
            return None
        raw_sym = okx_inst_id or (symbol + "M" if symbol.endswith("USDT") else symbol)
        c_url = f"https://api-futures.kucoin.com/api/v1/contracts/{raw_sym}"
        if need_depth:
            ob_url = f"https://api-futures.kucoin.com/api/v1/level2/depth20?symbol={raw_sym}"
            c_data, ob_data = await asyncio.gather(_fetch_json(session, c_url), _fetch_json(session, ob_url))
            if not isinstance(c_data, dict) or not isinstance(ob_data, dict):
                return None
            ob_res = ob_data.get("data") or {}
            bids = ob_res.get("bids") or []
            asks = ob_res.get("asks") or []
            if not bids or not asks:
                return None
            live_bid = _safe_float(bids[0][0])
            live_ask = _safe_float(asks[0][0])
            live_bid_usd = live_bid * _safe_float(bids[0][1]) * okx_ct_val
            live_ask_usd = live_ask * _safe_float(asks[0][1]) * okx_ct_val
        else:
            c_data = await _fetch_json(session, c_url)
            if not isinstance(c_data, dict):
                return None
            live_bid = ws_bid
            live_ask = ws_ask
            live_bid_usd = ws_wall_usd
            live_ask_usd = ws_wall_usd
        c_res = c_data.get("data") or {}
        live_mark = _safe_float(c_res.get("markPrice"), prefetched_mark)
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult
        ct_val_for_wall = okx_ct_val
    else:
        return None

    # Сначала проверяем живой REST-стакан против реальной REST-планки.
    # Если за 300-500мс полёта REST цена чуть отскочила, проверяем исходный WS-тик против ТОЙ ЖЕ реальной REST-планки.
    eff_spread_pct = _effective_spread_pct(max(live_bid_usd, live_ask_usd, ws_wall_usd))
    hit = _detect_corridor_hit(
        best_bid=live_bid,
        best_ask=live_ask,
        upper_limit=live_upper,
        lower_limit=live_lower,
        tick_size=tick_size,
        touch_pct=UPTICK_TOUCH_PCT,
        max_spread_pct=eff_spread_pct,
    )
    if hit is None and ws_bid > 0 and ws_ask > 0:
        hit = _detect_corridor_hit(
            best_bid=ws_bid,
            best_ask=ws_ask,
            upper_limit=live_upper,
            lower_limit=live_lower,
            tick_size=tick_size,
            touch_pct=UPTICK_TOUCH_PCT,
            max_spread_pct=eff_spread_pct,
        )
    if hit is None:
        return None

    side, limit_px, ref_px = hit
    wall_usd = _calc_corridor_wall_usd(
        bids=bids,
        asks=asks,
        limit_price=limit_px,
        ct_val=ct_val_for_wall,
        band_pct=UPTICK_WALL_BAND_PCT,
    )
    if wall_usd <= 0:
        wall_usd = round(max(live_bid_usd, live_ask_usd, ws_wall_usd), 2)
    else:
        wall_usd = round(max(wall_usd, ws_wall_usd), 2)

    if wall_usd < UPTICK_MIN_WALL_USD:
        return None

    return side, ref_px, limit_px, live_mark, live_vol, wall_usd


# ==================== ДВИЖОК АПТИКОВ ====================

class UptickEngine:
    """
    Движок детекции Аптиков по ценовому коридору биржи с живой сверкой
    актуальной планки и реальной плотности в стакане.
    """

    def __init__(self, on_uptick: Callable[[UptickEvent], Any]) -> None:
        self.on_uptick = on_uptick
        self.config: Dict[str, Any] = normalize_uptick_config(None)
        # (exchange, symbol) -> (side, ts, vol24h, wall_usd)
        self._active: Dict[Tuple[str, str], Tuple[UptickSide, float, float, float]] = {}
        # (exchange, symbol, side) -> last_alert_ts
        self._cooldown: Dict[Tuple[str, str, UptickSide], float] = {}
        # (exchange, symbol) -> last_verify_ts (ограничивает частоту REST-сверок)
        self._last_verify: Dict[Tuple[str, str], float] = {}
        self._in_flight: Set[Tuple[str, str]] = set()
        # Быстрое WS-подтверждение залипания (2+ тика за 0.12–2.0с без задержки REST):
        # (exchange, symbol, side) -> (first_ts, last_ts, hits)
        self._ws_confirm: Dict[Tuple[str, str, UptickSide], Tuple[float, float, int]] = {}
        # Счётчик «Аптик сегодня» (сбрасывается в 00:00 UTC): (utc_date, exchange, symbol) -> count
        self._daily_counts: Dict[Tuple[str, str, str], int] = {}
        self._daily_date: str = ""
        # Детектор ступенек / переставления планки (как на RAVEUSDT OKX):
        # (exchange, symbol, side) -> (last_limit_px, last_ts, steps_count, last_step_alert_ts)
        self._limit_steps: Dict[Tuple[str, str, UptickSide], Tuple[float, float, int, float]] = {}

    def _track_limit_step(self, exchange: str, symbol: str, side: UptickSide, limit_px: float, now: float) -> Tuple[int, bool]:
        """
        Отслеживает ступенчатое переставление границы коридора:
        - SHORT: планка sellLmt смещается вниз (< last * 0.9995)
        - LONG:  планка buyLmt смещается вверх (> last * 1.0005)
        Возвращает (steps_count, is_new_step_alert).
        """
        k = (exchange, symbol, side)
        prev = self._limit_steps.get(k)
        if prev is None or (now - prev[1]) > 45.0:
            self._limit_steps[k] = (limit_px, now, 1, 0.0)
            return 1, False
        last_lim, _, steps, last_step_alert = prev
        stepped = (
            (side == UptickSide.SHORT and limit_px < last_lim * 0.9995)
            or (side == UptickSide.LONG and limit_px > last_lim * 1.0005)
        )
        if stepped:
            steps += 1
            should_alert = steps >= 2 and (now - last_step_alert) >= 30.0
            self._limit_steps[k] = (limit_px, now, steps, now if should_alert else last_step_alert)
            return steps, should_alert
        self._limit_steps[k] = (last_lim, now, steps, last_step_alert)
        return steps, False

    def update_config(self, cfg: Dict[str, Any]) -> None:
        self.config = normalize_uptick_config(cfg)
        logger.info(
            "[UptickEngine] Конфиг обновлён: зона=%s%%, фильтр=%s%%, спред<=%s%%, стенка>=$%s, кд=%sс, тяжи_блок=%s",
            self.config["touch_pct"],
            self.config["prefilter_pct"],
            self.config["max_spread_pct"],
            self.config["min_wall_usd"],
            self.config["cooldown_sec"],
            self.config["block_heavy"],
        )

    def _next_daily_count(self, exchange: str, symbol: str) -> int:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if today != self._daily_date:
            self._daily_counts.clear()
            self._daily_date = today
        k = (today, exchange, symbol)
        cnt = self._daily_counts.get(k, 0) + 1
        self._daily_counts[k] = cnt
        return cnt

    async def evaluate_candidate(
        self,
        session: aiohttp.ClientSession,
        exchange: str,
        symbol: str,
        best_bid: float,
        best_ask: float,
        approx_upper: float,
        approx_lower: float,
        volume_24h_usd: float,
        tick_size: float = 0.0,
        rest_base: str = "",
        up_mult: float = 0.0,
        dn_mult: float = 0.0,
        okx_inst_id: str = "",
        okx_ct_val: float = 1.0,
        ws_wall_usd: float = 0.0,
        prefetched_upper: float = 0.0,
        prefetched_lower: float = 0.0,
        prefetched_mark: float = 0.0,
    ) -> None:
        if is_blacklisted_symbol(symbol):
            return
        ucfg = self.config
        if ucfg.get("block_heavy", False) and is_heavy_uptick_symbol(symbol):
            return
        if best_bid <= 0 or best_ask <= 0:
            return

        cfg_prefilter = float(ucfg.get("prefilter_pct", UPTICK_PREFILTER_PCT))
        cfg_touch = float(ucfg.get("touch_pct", UPTICK_TOUCH_PCT))
        cfg_spread = float(ucfg.get("max_spread_pct", UPTICK_WALL_1K_SPREAD_PCT))
        cfg_min_wall = float(ucfg.get("min_wall_usd", UPTICK_MIN_WALL_USD))
        cfg_cd = float(ucfg.get("cooldown_sec", UPTICK_COOLDOWN_SEC))

        # Предварительная быстрая проверка по WebSocket перед живой сверкой
        pre_spread = max(_effective_spread_pct(ws_wall_usd), cfg_spread, UPTICK_MAX_SPREAD_PCT * 2.0)
        pre_hit = _detect_corridor_hit(
            best_bid=best_bid,
            best_ask=best_ask,
            upper_limit=approx_upper,
            lower_limit=approx_lower,
            tick_size=tick_size,
            touch_pct=cfg_prefilter,
            max_spread_pct=pre_spread,
        )
        if pre_hit is None:
            return

        key = (exchange, symbol)
        if key in self._in_flight:
            return

        now = time.time()
        pre_side = pre_hit[0]
        cd_key = (exchange, symbol, pre_side)
        on_cd = (now - self._cooldown.get(cd_key, 0.0)) < cfg_cd

        # Сверхбыстрый WS-путь (50–250мс вместо 400–800мс REST-лага):
        # Для бирж с точной WS-границей подтверждаем залипание 2+ тиками подряд за 0.12–2.0с
        # с жёстким допуском касания и реальной стенкой прямо в стакане WS.
        spread_pct = ((best_ask - best_bid) / best_bid) * 100.0 if best_bid > 0 else 99.0
        eff_ws_spread = max(_effective_spread_pct(ws_wall_usd), cfg_spread)
        if (
            exchange in ("Binance", "OKX", "Bitget", "Aster", "Gate")
            and ws_wall_usd >= cfg_min_wall
            and (volume_24h_usd >= DEFAULT_MIN_VOLUME or ws_wall_usd >= UPTICK_BYPASS_VOL_WALL_USD)
        ):
            exact_ws_hit = _detect_corridor_hit(
                best_bid=best_bid,
                best_ask=best_ask,
                upper_limit=approx_upper,
                lower_limit=approx_lower,
                tick_size=tick_size,
                touch_pct=cfg_touch,
                max_spread_pct=eff_ws_spread,
            )
            if exact_ws_hit is not None:
                ws_side, ws_limit, ws_price = exact_ws_hit
                ws_key = (exchange, symbol, ws_side)
                steps_cnt, is_step_alert = self._track_limit_step(exchange, symbol, ws_side, ws_limit, now)
                if not on_cd or is_step_alert:
                    prev_ws = self._ws_confirm.get(ws_key)
                    if prev_ws is None or (now - prev_ws[1]) > 2.0:
                        self._ws_confirm[ws_key] = (now, now, 1)
                    else:
                        hits = prev_ws[2] + 1
                        span = now - prev_ws[0]
                        self._ws_confirm[ws_key] = (prev_ws[0], now, hits)
                        # Минимум 2 подтверждённых WS-тика с выдержкой >= 120мс отсекают одиночные шпильки
                        if hits >= 2 and span >= 0.12:
                            self._ws_confirm.pop(ws_key, None)
                            self._cooldown[ws_key] = now
                            live_mark = prefetched_mark if prefetched_mark > 0 else ((best_bid + best_ask) / 2.0)
                            self._active[key] = (ws_side, now, volume_24h_usd, round(ws_wall_usd, 2))
                            ev = UptickEvent(
                                exchange=exchange,
                                symbol=symbol,
                                side=ws_side,
                                price=ws_price,
                                limit_price=ws_limit,
                                mark_price=live_mark,
                                volume_24h_usd=volume_24h_usd,
                                wall_usd=round(ws_wall_usd, 2),
                                timestamp_utc=datetime.now(timezone.utc).strftime("%H:%M:%S"),
                                spread_pct=round(spread_pct, 2),
                                daily_count=self._next_daily_count(exchange, symbol),
                                step_count=steps_cnt,
                            )
                            await self.on_uptick(ev)
                            return

        # Ускоренная повторная REST-сверка (если стенка глубже 1-го уровня или биржа без точной WS-планки)
        min_gap = 5.0 if on_cd else 0.10
        if (now - self._last_verify.get(key, 0.0)) < min_gap:
            return

        self._in_flight.add(key)
        self._last_verify[key] = now
        try:
            verified = await verify_live_corridor(
                session=session,
                exchange=exchange,
                symbol=symbol,
                rest_base=rest_base,
                up_mult=up_mult,
                dn_mult=dn_mult,
                tick_size=tick_size,
                okx_inst_id=okx_inst_id,
                okx_ct_val=okx_ct_val,
                fallback_vol24h=volume_24h_usd,
                ws_bid=best_bid,
                ws_ask=best_ask,
                ws_wall_usd=ws_wall_usd,
                prefetched_upper=prefetched_upper,
                prefetched_lower=prefetched_lower,
                prefetched_mark=prefetched_mark,
            )
        finally:
            self._in_flight.discard(key)

        if verified is None:
            return

        side, live_price, live_limit, live_mark, live_vol, wall_usd = verified
        now = time.time()
        self._active[key] = (side, now, live_vol, wall_usd)
        cd_key = (exchange, symbol, side)
        steps_cnt, is_step_alert = self._track_limit_step(exchange, symbol, side, live_limit, now)

        if (now - self._cooldown.get(cd_key, 0.0) >= cfg_cd) or is_step_alert:
            self._cooldown[cd_key] = now
            ev = UptickEvent(
                exchange=exchange,
                symbol=symbol,
                side=side,
                price=live_price,
                limit_price=live_limit,
                mark_price=live_mark,
                volume_24h_usd=live_vol,
                wall_usd=wall_usd,
                timestamp_utc=datetime.now(timezone.utc).strftime("%H:%M:%S"),
                spread_pct=round(spread_pct, 2),
                daily_count=self._next_daily_count(exchange, symbol),
                step_count=steps_cnt,
            )
            await self.on_uptick(ev)

    def get_active_upticks(self) -> List[Tuple[str, str, UptickSide, float, float]]:
        now = time.time()
        expired = [k for k, (_, ts, _, _) in self._active.items() if now - ts > UPTICK_ACTIVE_TTL_SEC]
        for k in expired:
            self._active.pop(k, None)
        return [
            (ex, sym, side, vol, wall)
            for (ex, sym), (side, _, vol, wall) in self._active.items()
        ]


# ==================== WEBSOCKET-СКАНЕРЫ АПТИКОВ (4 БИРЖИ) ====================

async def _binance_style_uptick_ws(
    session: aiohttp.ClientSession,
    exchange_name: str,
    rest_base: str,
    ws_url: str,
    uptick_eng: UptickEngine,
) -> None:
    """
    Ускоренный WebSocket-сканер аптиков для Binance Futures и Aster Futures:
    - На Binance используется единый потиковый поток /ws/!bookTicker для ВСЕХ пар сразу (0мс задержка).
    - На Aster используется @bookTicker для TradFi + топ-120 + динамическая подписка горячих пар.
    - При касании границы коридора передаёт размер 1-го уровня стакана прямо из WS, чтобы
      делать всего 1 сверхбыстрый запрос /premiumIndex без лишнего /depth.
    """
    multipliers: Dict[str, Tuple[float, float]] = {}
    fast_multipliers: Dict[str, Tuple[float, float]] = {}
    tick_sizes: Dict[str, float] = {}
    tradfi_syms: Set[str] = set()
    mark_prices: Dict[str, float] = {}
    volumes_24h: Dict[str, float] = {}
    hot_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=300)
    last_info_ts = 0.0
    ws_single_url = ws_url.split("/stream?")[0] + "/ws"

    async def refresh_exchange_info() -> None:
        nonlocal last_info_ts
        try:
            async with session.get(f"{rest_base}/fapi/v1/exchangeInfo", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
            tradfi_cnt = 0
            for s in data.get("symbols") or []:
                sym = str(s.get("symbol") or "")
                if not sym or s.get("status") != "TRADING":
                    continue
                ctype = str(s.get("contractType") or "").upper()
                utype = str(s.get("underlyingType") or "").upper()
                sub = " ".join(str(x) for x in (s.get("underlyingSubType") or []))
                is_tradfi = (
                    _has_tradfi_keyword(ctype)
                    or (utype and utype != "COIN")
                    or _has_tradfi_keyword(sub)
                    or is_tradfi_uptick_symbol(sym)
                )
                if is_tradfi:
                    _register_tradfi_symbol(sym)
                    tradfi_syms.add(sym)
                    tradfi_cnt += 1
                if not (sym.endswith("USDT") or (is_tradfi and sym.endswith("USDC"))):
                    continue

                up_m, dn_m = 0.0, 0.0
                t_sz = 0.0
                for f in s.get("filters") or []:
                    ft = f.get("filterType")
                    if ft == "PERCENT_PRICE":
                        u = _safe_float(f.get("multiplierUp"))
                        d = _safe_float(f.get("multiplierDown"))
                        if u > 1.0 and 0.0 < d < 1.0:
                            up_m, dn_m = u, d
                    elif ft == "PRICE_FILTER":
                        t_sz = _safe_float(f.get("tickSize"))
                if up_m > 1.0 and 0.0 < dn_m < 1.0:
                    multipliers[sym] = (up_m, dn_m)
                    tick_sizes[sym] = t_sz
                    if not is_blacklisted_symbol(sym):
                        fast_multipliers[sym] = (up_m, dn_m)
                    else:
                        fast_multipliers.pop(sym, None)

            try:
                async with session.get(
                    f"{rest_base}/fapi/v1/ticker/24hr", timeout=aiohttp.ClientTimeout(total=10)
                ) as t_resp:
                    if t_resp.status == 200:
                        t_data = await t_resp.json()
                        if isinstance(t_data, list):
                            for it in t_data:
                                sym = str(it.get("symbol") or "")
                                if sym:
                                    volumes_24h[sym] = _safe_float(it.get("quoteVolume"))
            except Exception:
                pass

            last_info_ts = time.time()
            logger.info(
                "[%s Uptick WS] Загружены коридоры PERCENT_PRICE для %s пар (TradFi: %s)",
                exchange_name,
                len(multipliers),
                tradfi_cnt,
            )
        except Exception as exc:
            logger.warning("[%s Uptick WS] Ошибка exchangeInfo: %s", exchange_name, exc)

    async def fast_book_ticker_loop() -> None:
        req_id = 1
        while True:
            try:
                if not multipliers:
                    await asyncio.sleep(2)
                    continue

                pre_tol = UPTICK_PREFILTER_PCT / 100.0

                # На Binance подписываемся на общий поток !bookTicker (все пары в реальном времени, 0мс задержки)
                if exchange_name == "Binance":
                    all_bt_url = f"{ws_single_url}/!bookTicker"
                    async with session.ws_connect(all_bt_url, heartbeat=20, timeout=15) as bws:
                        logger.info("[Binance Fast !bookTicker WS] Подключён ко всем парам в реальном времени")
                        async for msg in bws:
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                    break
                                continue
                            d = json.loads(msg.data)
                            if not isinstance(d, dict) or "b" not in d or "a" not in d:
                                continue
                            sym = d.get("s") or ""
                            mult = fast_multipliers.get(sym)
                            if mult is None:
                                continue
                            mp = mark_prices.get(sym, 0.0)
                            if mp <= 0:
                                continue
                            bid = _safe_float(d.get("b"))
                            ask = _safe_float(d.get("a"))
                            if bid <= 0 or ask <= 0:
                                continue
                            up_m, dn_m = mult
                            upper = mp * up_m
                            lower = mp * dn_m
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_wall = max(bid * _safe_float(d.get("B")), ask * _safe_float(d.get("A")))
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange=exchange_name,
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=upper,
                                        approx_lower=lower,
                                        volume_24h_usd=volumes_24h.get(sym, 0.0),
                                        tick_size=tick_sizes.get(sym, 0.0),
                                        rest_base=rest_base,
                                        up_mult=up_m,
                                        dn_mult=dn_m,
                                        ws_wall_usd=ws_wall,
                                    )
                                )
                    continue

                allowed_crypto = [
                    (s, volumes_24h.get(s, 0.0))
                    for s in multipliers
                    if s not in tradfi_syms and not is_blacklisted_symbol(s)
                ]
                allowed_crypto.sort(key=lambda x: x[1], reverse=True)
                init_syms = list(
                    dict.fromkeys(
                        [s for s in tradfi_syms if s in multipliers]
                        + [s for s, _ in allowed_crypto[:180]]
                    )
                )
                if not init_syms:
                    await asyncio.sleep(5)
                    continue

                subscribed: Set[str] = set()
                started = time.time()
                async with session.ws_connect(ws_single_url, heartbeat=20, timeout=15) as bws:
                    for i in range(0, len(init_syms), 40):
                        chunk = init_syms[i : i + 40]
                        params = [f"{s.lower()}@bookTicker" for s in chunk]
                        await bws.send_json({"method": "SUBSCRIBE", "params": params, "id": req_id})
                        req_id += 1
                        subscribed.update(chunk)
                        await asyncio.sleep(0.1)

                    logger.info("[%s Fast BookTicker WS] Подписан на %s пар (реалтайм)", exchange_name, len(subscribed))

                    async def dynamic_sub_worker() -> None:
                        nonlocal req_id
                        while True:
                            sym = await hot_queue.get()
                            if sym in subscribed or sym not in multipliers or len(subscribed) >= 280:
                                continue
                            try:
                                await bws.send_json(
                                    {"method": "SUBSCRIBE", "params": [f"{sym.lower()}@bookTicker"], "id": req_id}
                                )
                                req_id += 1
                                subscribed.add(sym)
                            except Exception:
                                break

                    sub_task = asyncio.create_task(dynamic_sub_worker())
                    try:
                        async for msg in bws:
                            if time.time() - started > 1800:
                                break
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                    break
                                continue
                            d = json.loads(msg.data)
                            if not isinstance(d, dict) or "b" not in d or "a" not in d:
                                continue
                            sym = d.get("s") or ""
                            mult = fast_multipliers.get(sym)
                            if mult is None:
                                continue
                            mp = mark_prices.get(sym, 0.0)
                            if mp <= 0:
                                continue
                            bid = _safe_float(d.get("b"))
                            ask = _safe_float(d.get("a"))
                            if bid <= 0 or ask <= 0:
                                continue
                            up_m, dn_m = mult
                            upper = mp * up_m
                            lower = mp * dn_m
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_wall = max(bid * _safe_float(d.get("B")), ask * _safe_float(d.get("A")))
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange=exchange_name,
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=upper,
                                        approx_lower=lower,
                                        volume_24h_usd=volumes_24h.get(sym, 0.0),
                                        tick_size=tick_sizes.get(sym, 0.0),
                                        rest_base=rest_base,
                                        up_mult=up_m,
                                        dn_mult=dn_m,
                                        ws_wall_usd=ws_wall,
                                    )
                                )
                    finally:
                        sub_task.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("[%s Fast BookTicker WS] Переподключение через 5с: %s", exchange_name, exc)
                await asyncio.sleep(5)

    book_task = asyncio.create_task(fast_book_ticker_loop())
    try:
        while True:
            try:
                if time.time() - last_info_ts > 900 or not multipliers:
                    await refresh_exchange_info()
                async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                    logger.info("[%s Uptick WS] Подключён", exchange_name)
                    pre_tol = UPTICK_PREFILTER_PCT / 100.0
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = json.loads(msg.data)
                        stream = payload.get("stream") or ""
                        items = payload.get("data")
                        if not isinstance(items, list):
                            continue

                        if "markPrice" in stream:
                            for it in items:
                                sym = it.get("s")
                                mp = _safe_float(it.get("p"))
                                if sym and mp > 0:
                                    mark_prices[sym] = mp
                        elif "miniTicker" in stream:
                            if time.time() - last_info_ts > 1800:
                                asyncio.create_task(refresh_exchange_info())
                            for it in items:
                                sym = str(it.get("s") or "")
                                mult = multipliers.get(sym)
                                if mult is None:
                                    continue
                                vol = _safe_float(it.get("q"))
                                if vol > 0:
                                    volumes_24h[sym] = vol
                                if is_blacklisted_symbol(sym):
                                    continue
                                mp = mark_prices.get(sym, 0.0)
                                if mp <= 0:
                                    continue
                                lp = _safe_float(it.get("c"))
                                if lp <= 0:
                                    continue
                                up_m, dn_m = mult
                                upper = mp * up_m
                                lower = mp * dn_m

                                # Любую «спящую» монету ближе 2.5% к планке сразу переводим на потиковый @bookTicker
                                if lp >= upper * 0.975 or lp <= lower * 1.025:
                                    try:
                                        hot_queue.put_nowait(sym)
                                    except asyncio.QueueFull:
                                        pass

                                # Резервная страховка, если монета ещё не успела подписаться на @bookTicker
                                if lp >= upper * (1.0 - pre_tol) or lp <= lower * (1.0 + pre_tol):
                                    asyncio.create_task(
                                        uptick_eng.evaluate_candidate(
                                            session=session,
                                            exchange=exchange_name,
                                            symbol=sym,
                                            best_bid=lp,
                                            best_ask=lp,
                                            approx_upper=upper,
                                            approx_lower=lower,
                                            volume_24h_usd=vol,
                                            tick_size=tick_sizes.get(sym, 0.0),
                                            rest_base=rest_base,
                                            up_mult=up_m,
                                            dn_mult=dn_m,
                                        )
                                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[%s Uptick WS] Переподключение через 4с: %s", exchange_name, exc)
                await asyncio.sleep(4)
    finally:
        book_task.cancel()


async def bybit_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    WebSocket-сканер аптиков для Bybit Linear:
    - Кэш price-limit используется ТОЛЬКО как ориентир (TTL 5с + мгновенный сброс при сдвиге markPrice >= 0.15%).
    - Перед любым алертом всегда выполняется живая параллельная REST-сверка (price-limit + ticker + orderbook).
    """
    ws_url = "wss://stream.bybit.com/v5/public/linear"
    state: Dict[str, Dict[str, float]] = {}
    tick_sizes: Dict[str, float] = {}
    # sym -> (buyLmt, sellLmt, ts, mark_at_fetch)
    limits_cache: Dict[str, Tuple[float, float, float, float]] = {}
    in_flight_limits: Set[str] = set()

    async def refresh_and_check(sym: str) -> None:
        try:
            st = state.get(sym)
            if not st or st["mp"] <= 0:
                return
            lim_data = await _fetch_json(
                session,
                f"https://api.bybit.com/v5/market/price-limit?category=linear&symbol={sym}",
            )
            if not isinstance(lim_data, dict):
                return
            res = lim_data.get("result") or {}
            up = _safe_float(res.get("buyLmt"))
            dn = _safe_float(res.get("sellLmt"))
            if up <= 0 or dn <= 0:
                return
            limits_cache[sym] = (up, dn, time.time(), st["mp"])
            bid, ask = st["bid"], st["ask"]
            if bid > 0 and ask > 0:
                ws_wall = max(bid * st["bid_sz"], ask * st["ask_sz"])
                await uptick_eng.evaluate_candidate(
                    session=session,
                    exchange="Bybit",
                    symbol=sym,
                    best_bid=bid,
                    best_ask=ask,
                    approx_upper=up,
                    approx_lower=dn,
                    volume_24h_usd=st["vol"],
                    tick_size=tick_sizes.get(sym, 0.0),
                    ws_wall_usd=ws_wall,
                    prefetched_upper=up,
                    prefetched_lower=dn,
                    prefetched_mark=st["mp"],
                )
        finally:
            in_flight_limits.discard(sym)

    while True:
        try:
            tradfi_bybit: Set[str] = set()
            fresh_bybit: Set[str] = set()
            now_ms = time.time() * 1000.0
            inst_data = await _fetch_json(
                session,
                "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000",
                timeout_sec=10.0,
            )
            if isinstance(inst_data, dict):
                for it in (inst_data.get("result") or {}).get("list") or []:
                    sym = str(it.get("symbol") or "")
                    if not sym or str(it.get("status") or "") != "Trading":
                        continue
                    t_sz = _safe_float((it.get("priceFilter") or {}).get("tickSize"))
                    if t_sz > 0:
                        tick_sizes[sym] = t_sz
                    l_ts = _safe_float(it.get("launchTime"), 0.0)
                    if l_ts > 0 and (now_ms - l_ts) <= 7 * 86400 * 1000.0 and not is_blacklisted_symbol(sym):
                        fresh_bybit.add(sym)
                    if (
                        _has_tradfi_keyword(it.get("symbolType"))
                        or _has_tradfi_keyword(it.get("contractType"))
                        or _has_tradfi_keyword(it.get("displayName"))
                        or is_tradfi_uptick_symbol(sym)
                    ):
                        _register_tradfi_symbol(sym)
                        tradfi_bybit.add(sym)

            tk_data = await _fetch_json(
                session,
                "https://api.bybit.com/v5/market/tickers?category=linear",
                timeout_sec=10.0,
            )
            raw_list = ((tk_data or {}).get("result") or {}).get("list") or []

            tradfi_list: List[str] = []
            crypto_list: List[Tuple[str, float]] = []
            for it in raw_list:
                sym = str(it.get("symbol") or "")
                if not sym:
                    continue
                is_tf = sym in tradfi_bybit or is_tradfi_uptick_symbol(sym)
                if is_tf and (sym.endswith("USDT") or sym.endswith("USDC")):
                    tradfi_list.append(sym)
                    continue
                if sym.endswith("USDT") and not is_blacklisted_symbol(sym):
                    vol = _safe_float(it.get("turnover24h"))
                    crypto_list.append((sym, vol))

            crypto_list.sort(key=lambda x: x[1], reverse=True)
            symbols = list(dict.fromkeys(tradfi_list + list(fresh_bybit) + [x[0] for x in crypto_list[:350]]))
            if not symbols:
                await asyncio.sleep(15)
                continue

            started = time.time()
            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                for i in range(0, len(symbols), 10):
                    args = [f"tickers.{s}" for s in symbols[i : i + 10]]
                    await ws.send_json({"op": "subscribe", "args": args})
                logger.info(
                    "[Bybit Uptick WS] Подписан на %s пар (TradFi: %s)",
                    len(symbols),
                    len(tradfi_list),
                )

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send_json({"op": "ping"})
                        except Exception:
                            break

                ping_task = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = json.loads(msg.data)
                        if not str(payload.get("topic") or "").startswith("tickers."):
                            continue
                        d = payload.get("data")
                        if not isinstance(d, dict):
                            continue
                        sym = d.get("symbol") or ""
                        if not sym:
                            continue
                        st = state.setdefault(
                            sym,
                            {"mp": 0.0, "vol": 0.0, "bid": 0.0, "ask": 0.0, "bid_sz": 0.0, "ask_sz": 0.0},
                        )
                        if "markPrice" in d:
                            st["mp"] = _safe_float(d["markPrice"], st["mp"])
                        if "turnover24h" in d:
                            st["vol"] = _safe_float(d["turnover24h"], st["vol"])
                        if "bid1Price" in d:
                            st["bid"] = _safe_float(d["bid1Price"], st["bid"])
                        if "ask1Price" in d:
                            st["ask"] = _safe_float(d["ask1Price"], st["ask"])
                        if "bid1Size" in d:
                            st["bid_sz"] = _safe_float(d["bid1Size"], st["bid_sz"])
                        if "ask1Size" in d:
                            st["ask_sz"] = _safe_float(d["ask1Size"], st["ask_sz"])

                        mp, bid, ask = st["mp"], st["bid"], st["ask"]
                        if mp <= 0 or bid <= 0 or ask <= 0:
                            continue

                        dev_pct = max(abs(ask - mp), abs(bid - mp)) / mp * 100.0
                        min_dev = 0.20 if sym in tradfi_bybit else 0.40
                        if dev_pct < min_dev:
                            continue

                        now = time.time()
                        cached = limits_cache.get(sym)
                        # Считаем кэш актуальным не дольше 5с и только если markPrice не ушёл дальше 0.15%
                        cache_valid = (
                            cached is not None
                            and (now - cached[2]) < 5.0
                            and cached[3] > 0
                            and (abs(mp - cached[3]) / cached[3] * 100.0) < 0.15
                        )
                        if cache_valid:
                            up, dn = cached[0], cached[1]
                            if ask >= up * (1.0 - pre_tol) or bid <= dn * (1.0 + pre_tol):
                                ws_wall = max(bid * st["bid_sz"], ask * st["ask_sz"])
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange="Bybit",
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=up,
                                        approx_lower=dn,
                                        volume_24h_usd=st["vol"],
                                        tick_size=tick_sizes.get(sym, 0.0),
                                        ws_wall_usd=ws_wall,
                                        prefetched_mark=mp,
                                    )
                                )
                        elif sym not in in_flight_limits:
                            in_flight_limits.add(sym)
                            asyncio.create_task(refresh_and_check(sym))
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Bybit Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


async def okx_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    Ускоренный WebSocket-сканер аптиков для OKX SWAP:
    - Подписывается на потиковый канал bbo-tbt (10мс!) + price-limit (buyLmt/sellLmt) + mark-price.
    - Перед любым алертом всегда делает строгую живую REST-сверку (price-limit + books).
    """
    ws_url = "wss://ws.okx.com:8443/ws/v5/public"
    ct_vals: Dict[str, float] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}
    ws_limits: Dict[str, Tuple[float, float]] = {}

    while True:
        try:
            tradfi_okx: Set[str] = set()
            fresh_okx: List[str] = []
            now_ms = time.time() * 1000.0
            inst_data = await _fetch_json(
                session,
                "https://www.okx.com/api/v5/public/instruments?instType=SWAP",
                timeout_sec=10.0,
            )
            for it in (inst_data or {}).get("data") or []:
                iid = str(it.get("instId") or "")
                if not (iid.endswith("-USDT-SWAP") or iid.endswith("-USDC-SWAP")):
                    continue
                ct_vals[iid] = _safe_float(it.get("ctVal"), 1.0)
                tick_sizes[iid] = _safe_float(it.get("tickSz"), 0.0)
                l_ts = _safe_float(it.get("listTime"), 0.0)
                if l_ts > 0 and (now_ms - l_ts) <= 7 * 86400 * 1000.0 and not is_blacklisted_symbol(iid):
                    fresh_okx.append(iid)
                cat = str(it.get("instCategory") or "")
                if (cat and cat != "1") or _has_tradfi_keyword(it.get("instFamily")) or is_tradfi_uptick_symbol(iid):
                    _register_tradfi_symbol(iid)
                    tradfi_okx.add(iid)

            tk_data = await _fetch_json(
                session,
                "https://www.okx.com/api/v5/market/tickers?instType=SWAP",
                timeout_sec=10.0,
            )

            tradfi_ids: List[str] = []
            crypto_items: List[Tuple[str, float]] = []
            for it in (tk_data or {}).get("data") or []:
                iid = str(it.get("instId") or "")
                if not (iid.endswith("-USDT-SWAP") or iid.endswith("-USDC-SWAP")):
                    continue
                vol_usd = _safe_float(it.get("volCcy24h")) * _safe_float(it.get("last"))
                vol_24h_map[iid] = vol_usd
                if iid in tradfi_okx or is_tradfi_uptick_symbol(iid):
                    tradfi_ids.append(iid)
                    continue
                if not iid.endswith("-USDT-SWAP") or is_blacklisted_symbol(iid):
                    continue
                crypto_items.append((iid, vol_usd))

            # Приоритет OKX: новые листинги (<=7 дней, даже с 0 объёмом) + TradFi + тонкие/средние альты
            crypto_items.sort(key=lambda x: x[1], reverse=True)
            mid_thin = [x[0] for x in crypto_items if x[1] <= 50_000_000.0]
            top_liq = [x[0] for x in crypto_items[:160]]
            inst_ids = list(dict.fromkeys(fresh_okx + tradfi_ids + mid_thin[:200] + top_liq))[:320]
            if not inst_ids:
                await asyncio.sleep(15)
                continue

            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            # Разгружаем OKX: 2 независимых WS-шарда по <=160 пар и только 2 канала (bbo-tbt + price-limit)
            mid_idx = max(1, len(inst_ids) // 2)
            shards = [s for s in (inst_ids[:mid_idx], inst_ids[mid_idx:]) if s]

            async def _run_okx_shard(shard_idx: int, shard_ids: List[str]) -> None:
                started = time.time()
                async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                    for i in range(0, len(shard_ids), 20):
                        chunk = shard_ids[i : i + 20]
                        args = []
                        for iid in chunk:
                            args.append({"channel": "bbo-tbt", "instId": iid})
                            args.append({"channel": "price-limit", "instId": iid})
                        await ws.send_json({"op": "subscribe", "args": args})
                        await asyncio.sleep(0.12)
                    logger.info(
                        "[OKX Uptick WS #%s] Подписан на %s пар (bbo-tbt 10мс + price-limit)",
                        shard_idx,
                        len(shard_ids),
                    )

                    async def pinger() -> None:
                        while True:
                            await asyncio.sleep(20)
                            try:
                                await ws.send_str("ping")
                            except Exception:
                                break

                    ping_task = asyncio.create_task(pinger())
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
                            payload = json.loads(msg.data)
                            arg = payload.get("arg") or {}
                            ch = arg.get("channel")
                            arr = payload.get("data") or []
                            if not arr:
                                continue
                            d = arr[0]
                            iid = d.get("instId") or arg.get("instId") or ""
                            if not iid:
                                continue

                            if ch == "price-limit":
                                up = _safe_float(d.get("buyLmt"))
                                dn = _safe_float(d.get("sellLmt"))
                                if up > 0 and dn > 0:
                                    ws_limits[iid] = (up, dn)
                            elif ch == "bbo-tbt":
                                lim = ws_limits.get(iid)
                                if lim is None:
                                    continue
                                bids_arr = d.get("bids") or []
                                asks_arr = d.get("asks") or []
                                if not bids_arr or not asks_arr:
                                    continue
                                bid = _safe_float(bids_arr[0][0])
                                bid_sz = _safe_float(bids_arr[0][1])
                                ask = _safe_float(asks_arr[0][0])
                                ask_sz = _safe_float(asks_arr[0][1])
                                if bid <= 0 or ask <= 0:
                                    continue
                                up, dn = lim
                                if ask >= up * (1.0 - pre_tol) or bid <= dn * (1.0 + pre_tol):
                                    ct_v = ct_vals.get(iid, 1.0)
                                    ws_wall = max(bid * bid_sz * ct_v, ask * ask_sz * ct_v)
                                    sym_clean = iid.replace("-USDT-SWAP", "USDT").replace("-USDC-SWAP", "USDC")
                                    asyncio.create_task(
                                        uptick_eng.evaluate_candidate(
                                            session=session,
                                            exchange="OKX",
                                            symbol=sym_clean,
                                            best_bid=bid,
                                            best_ask=ask,
                                            approx_upper=up,
                                            approx_lower=dn,
                                            volume_24h_usd=vol_24h_map.get(iid, 0.0),
                                            tick_size=tick_sizes.get(iid, 0.0),
                                            okx_inst_id=iid,
                                            okx_ct_val=ct_v,
                                            ws_wall_usd=ws_wall,
                                            prefetched_mark=(bid + ask) / 2.0,
                                        )
                                    )
                    finally:
                        ping_task.cancel()

            await asyncio.gather(*(_run_okx_shard(idx + 1, sh) for idx, sh in enumerate(shards)))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[OKX Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


async def bitget_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    WebSocket-сканер аптиков для Bitget USDT-FUTURES:
    - Загружает официальные buyLimitPriceRatio / sellLimitPriceRatio из /api/v2/mix/market/contracts.
    - Подписывается на books1 (20мс BBO) + ticker (markPrice, usdtVolume).
    - Перед каждым алертом всегда делает строгую живую REST-сверку (ticker + merge-depth).
    """
    ws_url = "wss://ws.bitget.com/v2/ws/public"
    multipliers: Dict[str, Tuple[float, float]] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}

    while True:
        try:
            tradfi_bg: Set[str] = set()
            c_data = await _fetch_json(
                session,
                "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES",
                timeout_sec=10.0,
            )
            for it in (c_data or {}).get("data") or []:
                sym = str(it.get("symbol") or "")
                if not sym or str(it.get("symbolStatus") or "").lower() not in ("normal", ""):
                    continue
                if not sym.endswith("USDT"):
                    continue
                buy_r = _safe_float(it.get("buyLimitPriceRatio"))
                sell_r = _safe_float(it.get("sellLimitPriceRatio"))
                if buy_r <= 0 or sell_r <= 0 or sell_r >= 1.0:
                    continue
                multipliers[sym] = (1.0 + buy_r, 1.0 - sell_r)

                p_place = int(_safe_float(it.get("pricePlace"), 0))
                p_step = _safe_float(it.get("priceEndStep"), 1.0)
                if p_place > 0 and p_step > 0:
                    tick_sizes[sym] = p_step * (10.0 ** (-p_place))

                is_rwa = str(it.get("isRwa") or "").upper() == "YES"
                if (
                    is_rwa
                    or _has_tradfi_keyword(it.get("symbolType"))
                    or _has_tradfi_keyword(it.get("category"))
                    or is_tradfi_uptick_symbol(sym)
                ):
                    _register_tradfi_symbol(sym)
                    tradfi_bg.add(sym)

            tk_data = await _fetch_json(
                session,
                "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
                timeout_sec=10.0,
            )
            tradfi_syms: List[str] = []
            crypto_items: List[Tuple[str, float]] = []
            for it in (tk_data or {}).get("data") or []:
                sym = str(it.get("symbol") or "")
                if sym not in multipliers:
                    continue
                vol_usd = _safe_float(it.get("usdtVolume"))
                vol_24h_map[sym] = vol_usd
                mp = _safe_float(it.get("markPrice"))
                if mp > 0:
                    mark_prices[sym] = mp
                if sym in tradfi_bg or is_tradfi_uptick_symbol(sym):
                    tradfi_syms.append(sym)
                    continue
                if is_blacklisted_symbol(sym):
                    continue
                crypto_items.append((sym, vol_usd))

            crypto_items.sort(key=lambda x: x[1], reverse=True)
            symbols = list(dict.fromkeys(tradfi_syms + [x[0] for x in crypto_items[:250]]))
            if not symbols:
                await asyncio.sleep(15)
                continue

            started = time.time()
            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                for i in range(0, len(symbols), 15):
                    chunk = symbols[i : i + 15]
                    args = []
                    for sym in chunk:
                        args.append({"instType": "USDT-FUTURES", "channel": "books1", "instId": sym})
                        args.append({"instType": "USDT-FUTURES", "channel": "ticker", "instId": sym})
                    await ws.send_json({"op": "subscribe", "args": args})
                    await asyncio.sleep(0.15)
                logger.info(
                    "[Bitget Uptick WS] Подписан на %s пар (books1 20мс + ticker, TradFi: %s)",
                    len(symbols),
                    len(tradfi_syms),
                )

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(25)
                        try:
                            await ws.send_str("ping")
                        except Exception:
                            break

                ping_task = asyncio.create_task(pinger())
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
                        payload = json.loads(msg.data)
                        arg = payload.get("arg") or {}
                        ch = arg.get("channel")
                        arr = payload.get("data") or []
                        if not arr:
                            continue
                        d = arr[0]
                        sym = str(arg.get("instId") or d.get("instId") or d.get("symbol") or "")
                        if not sym:
                            continue

                        if ch == "ticker":
                            mp = _safe_float(d.get("markPrice"))
                            if mp > 0:
                                mark_prices[sym] = mp
                            v = _safe_float(d.get("usdtVolume"))
                            if v > 0:
                                vol_24h_map[sym] = v
                        elif ch == "books1":
                            mult = multipliers.get(sym)
                            if mult is None:
                                continue
                            mp = mark_prices.get(sym, 0.0)
                            if mp <= 0:
                                continue
                            bids_arr = d.get("bids") or []
                            asks_arr = d.get("asks") or []
                            if not bids_arr or not asks_arr:
                                continue
                            bid = _safe_float(bids_arr[0][0])
                            bid_sz = _safe_float(bids_arr[0][1])
                            ask = _safe_float(asks_arr[0][0])
                            ask_sz = _safe_float(asks_arr[0][1])
                            if bid <= 0 or ask <= 0:
                                continue
                            up_m, dn_m = mult
                            upper = mp * up_m
                            lower = mp * dn_m
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_wall = max(bid * bid_sz, ask * ask_sz)
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange="Bitget",
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=upper,
                                        approx_lower=lower,
                                        volume_24h_usd=vol_24h_map.get(sym, 0.0),
                                        tick_size=tick_sizes.get(sym, 0.0),
                                        up_mult=up_m,
                                        dn_mult=dn_m,
                                        ws_wall_usd=ws_wall,
                                        prefetched_mark=mp,
                                    )
                                )
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Bitget Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


async def gate_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    WebSocket-сканер аптиков для Gate.io USDT Perpetual:
    - Берёт официальный order_price_deviate из /api/v4/futures/usdt/contracts.
    - Подписывается на futures.book_ticker + futures.tickers (mark_price) на wss://fx-ws.gateio.ws/v4/ws/usdt.
    """
    ws_url = "wss://fx-ws.gateio.ws/v4/ws/usdt"
    multipliers: Dict[str, Tuple[float, float]] = {}
    quanto_map: Dict[str, float] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}

    while True:
        try:
            c_data = await _fetch_json(session, "https://api.gateio.ws/api/v4/futures/usdt/contracts", timeout_sec=10.0)
            tradfi_gate: Set[str] = set()
            if isinstance(c_data, list):
                for it in c_data:
                    c = str(it.get("name") or "")
                    if not c.endswith("_USDT") or it.get("in_delisting"):
                        continue
                    dev = _safe_float(it.get("order_price_deviate"))
                    if not (0.005 <= dev <= 0.5):
                        continue
                    multipliers[c] = (1.0 + dev, 1.0 - dev)
                    quanto_map[c] = _safe_float(it.get("quanto_multiplier"), 1.0)
                    tick_sizes[c] = _safe_float(it.get("order_price_round"), 0.0)
                    mp = _safe_float(it.get("mark_price"))
                    if mp > 0:
                        mark_prices[c] = mp
                    if _has_tradfi_keyword(it.get("contract_type")) or is_tradfi_uptick_symbol(c):
                        _register_tradfi_symbol(c)
                        tradfi_gate.add(c)

            tk_data = await _fetch_json(session, "https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout_sec=10.0)
            tradfi_list: List[str] = []
            crypto_items: List[Tuple[str, float]] = []
            if isinstance(tk_data, list):
                for it in tk_data:
                    c = str(it.get("contract") or "")
                    if c not in multipliers:
                        continue
                    v = _safe_float(it.get("volume_24h_quote") or it.get("volume_24h_settle"))
                    vol_24h_map[c] = v
                    mp = _safe_float(it.get("mark_price"))
                    if mp > 0:
                        mark_prices[c] = mp
                    if c in tradfi_gate or is_tradfi_uptick_symbol(c):
                        tradfi_list.append(c)
                        continue
                    if is_blacklisted_symbol(c):
                        continue
                    crypto_items.append((c, v))

            crypto_items.sort(key=lambda x: x[1], reverse=True)
            contracts = list(dict.fromkeys(tradfi_list + [x[0] for x in crypto_items[:220]]))
            if not contracts:
                await asyncio.sleep(15)
                continue

            started = time.time()
            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                now_i = int(time.time())
                for i in range(0, len(contracts), 25):
                    chunk = contracts[i : i + 25]
                    await ws.send_json({"time": now_i, "channel": "futures.book_ticker", "event": "subscribe", "payload": chunk})
                    await ws.send_json({"time": now_i, "channel": "futures.tickers", "event": "subscribe", "payload": chunk})
                    await asyncio.sleep(0.1)
                logger.info("[Gate Uptick WS] Подписан на %s пар (TradFi: %s)", len(contracts), len(tradfi_list))

                async for msg in ws:
                    if time.time() - started > 1800:
                        break
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        continue
                    payload = json.loads(msg.data)
                    if payload.get("event") != "update":
                        continue
                    ch = payload.get("channel")
                    res = payload.get("result")
                    if ch == "futures.tickers":
                        items = res if isinstance(res, list) else ([res] if isinstance(res, dict) else [])
                        for it in items:
                            c = str(it.get("contract") or "")
                            mp = _safe_float(it.get("mark_price"))
                            if c and mp > 0:
                                mark_prices[c] = mp
                            v = _safe_float(it.get("volume_24h_quote") or it.get("volume_24h_settle"))
                            if c and v > 0:
                                vol_24h_map[c] = v
                    elif ch == "futures.book_ticker" and isinstance(res, dict):
                        c = str(res.get("contract") or res.get("s") or "")
                        mult = multipliers.get(c)
                        if mult is None:
                            continue
                        mp = mark_prices.get(c, 0.0)
                        if mp <= 0:
                            continue
                        bid = _safe_float(res.get("bid_price") or res.get("b"))
                        ask = _safe_float(res.get("ask_price") or res.get("a"))
                        if bid <= 0 or ask <= 0:
                            continue
                        up_m, dn_m = mult
                        upper = mp * up_m
                        lower = mp * dn_m
                        if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                            qm = quanto_map.get(c, 1.0)
                            ws_wall = max(
                                bid * _safe_float(res.get("bid_size") or res.get("B")) * qm,
                                ask * _safe_float(res.get("ask_size") or res.get("A")) * qm,
                            )
                            sym_clean = c.replace("_USDT", "USDT")
                            asyncio.create_task(
                                uptick_eng.evaluate_candidate(
                                    session=session,
                                    exchange="Gate",
                                    symbol=sym_clean,
                                    best_bid=bid,
                                    best_ask=ask,
                                    approx_upper=upper,
                                    approx_lower=lower,
                                    volume_24h_usd=vol_24h_map.get(c, 0.0),
                                    tick_size=tick_sizes.get(c, 0.0),
                                    up_mult=up_m,
                                    dn_mult=dn_m,
                                    okx_inst_id=c,
                                    okx_ct_val=qm,
                                    ws_wall_usd=ws_wall,
                                    prefetched_mark=mp,
                                )
                            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Gate Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


async def kucoin_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    WebSocket-сканер аптиков для KuCoin Futures:
    - Получает bullet-public токен и подписывается на /contractMarket/tickerV2 + /contract/instrument (markPrice).
    - Использует ценовой коридор ±5% от markPrice с живой REST-сверкой контракта и стакана.
    """
    multipliers: Dict[str, Tuple[float, float]] = {}
    ct_vals: Dict[str, float] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}

    while True:
        try:
            c_data = await _fetch_json(session, "https://api-futures.kucoin.com/api/v1/contracts/active", timeout_sec=10.0)
            crypto_items: List[Tuple[str, float]] = []
            for it in (c_data or {}).get("data") or []:
                raw_sym = str(it.get("symbol") or "")
                if not raw_sym.endswith("USDTM"):
                    continue
                clean_sym = raw_sym[:-1]
                if is_blacklisted_symbol(clean_sym):
                    continue
                # Точный ценовой коридор контракта KuCoin (если биржа отдаёт отклонение, иначе стандартные ±5%)
                dev = _safe_float(it.get("priceLimit") or it.get("orderPriceDeviate") or it.get("limitUp"), 0.0)
                if 0.01 <= dev <= 0.30:
                    multipliers[raw_sym] = (1.0 + dev, 1.0 - dev)
                else:
                    multipliers[raw_sym] = (1.05, 0.95)
                ct_vals[raw_sym] = _safe_float(it.get("multiplier"), 1.0)
                tick_sizes[raw_sym] = _safe_float(it.get("tickSize"), 0.0)
                mp = _safe_float(it.get("markPrice"))
                if mp > 0:
                    mark_prices[raw_sym] = mp
                v = _safe_float(it.get("turnoverOf24h"))
                vol_24h_map[raw_sym] = v
                crypto_items.append((raw_sym, v))

            crypto_items.sort(key=lambda x: x[1], reverse=True)
            raw_syms = [x[0] for x in crypto_items[:150]]
            if not raw_syms:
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
            endpoint = str(servers[0].get("endpoint") or "")
            ws_url = f"{endpoint}?token={token}"

            started = time.time()
            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                for i in range(0, len(raw_syms), 25):
                    chunk = ",".join(raw_syms[i : i + 25])
                    await ws.send_json({"id": f"tk-{i}", "type": "subscribe", "topic": f"/contractMarket/tickerV2:{chunk}", "response": False})
                    await ws.send_json({"id": f"mp-{i}", "type": "subscribe", "topic": f"/contract/instrument:{chunk}", "response": False})
                    await asyncio.sleep(0.12)
                logger.info("[KuCoin Uptick WS] Подписан на %s пар", len(raw_syms))

                async def pinger() -> None:
                    while True:
                        await asyncio.sleep(18)
                        try:
                            await ws.send_json({"id": str(int(time.time())), "type": "ping"})
                        except Exception:
                            break

                ping_task = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if time.time() - started > 1800:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        payload = json.loads(msg.data)
                        if payload.get("type") != "message":
                            continue
                        topic = str(payload.get("topic") or "")
                        d = payload.get("data") or {}
                        if not isinstance(d, dict):
                            continue
                        raw_sym = str(d.get("symbol") or (topic.split(":", 1)[1] if ":" in topic else ""))
                        if not raw_sym:
                            continue

                        if topic.startswith("/contract/instrument:"):
                            mp = _safe_float(d.get("markPrice"))
                            if mp > 0:
                                mark_prices[raw_sym] = mp
                        elif topic.startswith("/contractMarket/tickerV2:"):
                            mult = multipliers.get(raw_sym)
                            if mult is None:
                                continue
                            mp = mark_prices.get(raw_sym, 0.0)
                            if mp <= 0:
                                continue
                            bid = _safe_float(d.get("bestBidPrice"))
                            ask = _safe_float(d.get("bestAskPrice"))
                            if bid <= 0 or ask <= 0:
                                continue
                            up_m, dn_m = mult
                            upper = mp * up_m
                            lower = mp * dn_m
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ct_v = ct_vals.get(raw_sym, 1.0)
                                ws_wall = max(
                                    bid * _safe_float(d.get("bestBidSize")) * ct_v,
                                    ask * _safe_float(d.get("bestAskSize")) * ct_v,
                                )
                                clean_sym = raw_sym[:-1] if raw_sym.endswith("USDTM") else raw_sym
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange="KuCoin",
                                        symbol=clean_sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=upper,
                                        approx_lower=lower,
                                        volume_24h_usd=vol_24h_map.get(raw_sym, 0.0),
                                        tick_size=tick_sizes.get(raw_sym, 0.0),
                                        up_mult=up_m,
                                        dn_mult=dn_m,
                                        okx_inst_id=raw_sym,
                                        okx_ct_val=ct_v,
                                        ws_wall_usd=ws_wall,
                                        prefetched_mark=mp,
                                    )
                                )
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[KuCoin Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


def create_uptick_tasks(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> List[asyncio.Task[Any]]:
    """Запускает 7 независимых WebSocket-сканеров Аптиков (Binance, Bybit, OKX, Bitget, Gate, KuCoin, Aster)."""
    return [
        asyncio.create_task(
            _binance_style_uptick_ws(
                session,
                "Binance",
                "https://fapi.binance.com",
                "wss://fstream.binance.com/stream?streams=!markPrice@arr@1s/!miniTicker@arr",
                uptick_eng,
            )
        ),
        asyncio.create_task(
            _binance_style_uptick_ws(
                session,
                "Aster",
                "https://fapi.asterdex.com",
                "wss://fstream.asterdex.com/stream?streams=!markPrice@arr@1s/!miniTicker@arr",
                uptick_eng,
            )
        ),
        asyncio.create_task(bybit_uptick_ws(session, uptick_eng)),
        asyncio.create_task(okx_uptick_ws(session, uptick_eng)),
        asyncio.create_task(bitget_uptick_ws(session, uptick_eng)),
        asyncio.create_task(gate_uptick_ws(session, uptick_eng)),
        asyncio.create_task(kucoin_uptick_ws(session, uptick_eng)),
    ]
