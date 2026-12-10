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

DEFAULT_MIN_VOLUME = 150_000.0
UPTICK_PREFILTER_PCT = 0.08       # Предварительный WS-порог близости к планке перед живой сверкой (%)
UPTICK_TOUCH_PCT = 0.05           # Точный допуск касания границы коридора на живой сверке (%)
UPTICK_MAX_SPREAD_PCT = 0.35      # Макс. отрыв противоположной стороны без явной стенки на планке (%)
UPTICK_WALL_BAND_PCT = 0.25       # Зона подсчёта реальной плотности вокруг планки (±%)
UPTICK_WALL_LOCK_MIN_USD = 2_500.0   # Мин. стенка прямо на планке ($2.5k–$4k+), при которой широкий спред не блокирует сигнал
UPTICK_WALL_LOCK_IMBALANCE = 2.5     # Мин. перекос плотности на закрытой стороне (block_wall / opp_wall)
UPTICK_BYPASS_VOL_WALL_USD = 3_000.0 # Стенка от $3k у планки обходит фильтр 24ч оборота (для новых листингов)
UPTICK_FASTPATH_MAX_AGE_SEC = 6.0    # Макс. возраст WS markPrice/price-limit для мгновенного 0мс алерта без REST (OKX шлёт раз в ~5с)
UPTICK_PRE_PROGRESS_MIN = 0.90       # Ранний алерт «Подлёт к планке»: цена прошла >= 90% коридора от markPrice до планки
UPTICK_PRE_MIN_CORRIDOR_PCT = 1.5    # Мин. ширина коридора от markPrice до планки (%) для раннего алерта
UPTICK_PRE_MIN_WALL_USD = 2_500.0    # Мин. плотность в 1-м уровне стакана ($) для раннего алерта «Подлёт к планке»
UPTICK_PRE_COOLDOWN_SEC = 120.0      # Кулдаун раннего предупреждения (не блокирует основной сигнал Аптика)
UPTICK_STEP_WINDOW_SEC = 75.0     # Окно отслеживания перестановки плотности по ступенькам планки (сек)
UPTICK_STEP_MIN_MOVE_PCT = 0.25   # Мин. сдвиг планки (%), чтобы засчитать перестановку плотности
try:
    UPTICK_MIN_WALL_USD = max(0.0, float(os.getenv("UPTICK_MIN_WALL_USD") or 1_000.0))
except ValueError:
    UPTICK_MIN_WALL_USD = 1_000.0  # Мин. реальная плотность в стакане у планки ($)
UPTICK_COOLDOWN_SEC = 180.0       # 3 минуты между повторами аптика по монете
UPTICK_ACTIVE_TTL_SEC = 20.0      # Сколько секунд аптик считается активным в Лайве
ALL_UPTICK_EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "Aster"]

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
    imbalance_ratio: float = 0.0
    step_count: int = 1
    step_pct: float = 0.0
    is_pre_alert: bool = False
    corridor_pct: float = 100.0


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


def is_blacklisted_symbol(symbol: str) -> bool:
    """
    Фильтр для Аптиков: отсекает ТОЛЬКО тяжеловесов крипто-рынка и стейблкоины.
    Акции, ETF, металлы и нефть/газ всегда разрешены.
    """
    if is_tradfi_uptick_symbol(symbol):
        return False
    base = extract_base_asset(symbol)
    if not base:
        return True
    if base in HEAVY_COINS_BLACKLIST:
        return True
    clean_dot = base.replace(".", "")
    if clean_dot in HEAVY_COINS_BLACKLIST:
        return True
    for suf in ("X", "2L", "2S", "3L", "3S", "5L", "5S"):
        if len(clean_dot) >= len(suf) + 3 and clean_dot.endswith(suf):
            if clean_dot[: -len(suf)] in HEAVY_COINS_BLACKLIST:
                return True
    return False


def _detect_corridor_hit(
    best_bid: float,
    best_ask: float,
    upper_limit: float,
    lower_limit: float,
    tick_size: float = 0.0,
    touch_pct: float = UPTICK_TOUCH_PCT,
    max_spread_pct: float = UPTICK_MAX_SPREAD_PCT,
    bid_wall_usd: float = 0.0,
    ask_wall_usd: float = 0.0,
) -> Optional[Tuple[UptickSide, float, float]]:
    """
    Проверяет условие Аптика (покупки или продажи закрыты у границы ценового коридора биржи):
      - LONG  (покупки закрыты на верхней планке upper_limit):
          1) Классика: best_ask упёрся в upper_limit, best_bid прижат к upper_limit;
          2) Стенка на планке: best_bid стоит прямо на upper_limit с плотностью и перекосом
             (даже если best_ask оторван вверх на широкий спред).
      - SHORT (продажи закрыты на нижней планке lower_limit):
          1) Классика: best_bid упёрся в lower_limit, best_ask прижат к lower_limit;
          2) Стенка на планке: best_ask стоит прямо на lower_limit с плотностью и перекосом
             (даже если best_bid оторван вниз на широкий спред, как при ступенчатой планке OKX).
    Возвращает (side, limit_price, ref_price) или None.
    """
    if best_bid <= 0 or best_ask <= 0 or best_bid > best_ask:
        return None

    if upper_limit > 0:
        touch_tol = max(upper_limit * (touch_pct / 100.0), tick_size * 1.5)
        spread_tol = max(upper_limit * (max_spread_pct / 100.0), tick_size * 3.0)
        # 1) Плотный упор обеих сторон в верхнюю планку
        if best_ask >= (upper_limit - touch_tol) and best_bid >= (upper_limit - spread_tol):
            return UptickSide.LONG, upper_limit, best_bid
        # 2) Покупки закрыты: плотность скопилась на best_bid прямо у upper_limit (спред вверх может быть широким)
        wall_pin_tol = max(upper_limit * 0.0015, tick_size * 2.0)
        has_bid_lock = (
            bid_wall_usd >= UPTICK_WALL_LOCK_MIN_USD
            and (bid_wall_usd >= max(ask_wall_usd, 1.0) * UPTICK_WALL_LOCK_IMBALANCE or bid_wall_usd >= UPTICK_BYPASS_VOL_WALL_USD)
        )
        if has_bid_lock and best_bid >= (upper_limit - wall_pin_tol) and best_ask >= (upper_limit - touch_tol):
            return UptickSide.LONG, upper_limit, best_bid

    if lower_limit > 0:
        touch_tol = max(lower_limit * (touch_pct / 100.0), tick_size * 1.5)
        spread_tol = max(lower_limit * (max_spread_pct / 100.0), tick_size * 3.0)
        # 1) Плотный упор обеих сторон в нижнюю планку
        if best_bid <= (lower_limit + touch_tol) and best_ask <= (lower_limit + spread_tol):
            return UptickSide.SHORT, lower_limit, best_ask
        # 2) Продажи закрыты: плотность скопилась на best_ask прямо у lower_limit (спред вниз может быть широким)
        wall_pin_tol = max(lower_limit * 0.0015, tick_size * 2.0)
        has_ask_lock = (
            ask_wall_usd >= UPTICK_WALL_LOCK_MIN_USD
            and (ask_wall_usd >= max(bid_wall_usd, 1.0) * UPTICK_WALL_LOCK_IMBALANCE or ask_wall_usd >= UPTICK_BYPASS_VOL_WALL_USD)
        )
        if has_ask_lock and best_ask <= (lower_limit + wall_pin_tol) and best_bid <= (lower_limit + touch_tol):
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


def _calc_corridor_wall_sides(
    bids: List[Any],
    asks: List[Any],
    limit_price: float,
    ct_val: float = 1.0,
    band_pct: float = UPTICK_WALL_BAND_PCT,
) -> Tuple[float, float]:
    """
    Считает реальную плотность в стакане вблизи границы ценового коридора (±band_pct от limit_price)
    по топ-10 уровням отдельно для BID и ASK и возвращает (bid_wall_usd, ask_wall_usd).
    """
    if limit_price <= 0:
        return 0.0, 0.0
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
        return round(total, 2)

    return _sum_side(bids), _sum_side(asks)


def _calc_corridor_wall_usd(
    bids: List[Any],
    asks: List[Any],
    limit_price: float,
    ct_val: float = 1.0,
    band_pct: float = UPTICK_WALL_BAND_PCT,
) -> float:
    bid_w, ask_w = _calc_corridor_wall_sides(bids, asks, limit_price, ct_val=ct_val, band_pct=band_pct)
    return round(max(bid_w, ask_w), 2)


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
    ws_bid_usd: float = 0.0,
    ws_ask_usd: float = 0.0,
    prefetched_upper: float = 0.0,
    prefetched_lower: float = 0.0,
    prefetched_mark: float = 0.0,
    _retry: bool = False,
) -> Optional[Tuple[UptickSide, float, float, float, float, float, float]]:
    """
    Ускоренная живая сверка прямо в момент касания:
    - Берёт АКТУАЛЬНУЮ границу коридора биржи (markPrice*mult или buyLmt/sellLmt).
    - Раздельно оценивает плотность на BID и ASK, чтобы видеть закрытую сторону (покупки/продажи)
      и перекос плотности даже при широком спреде.
    - При рассинхроне сдвига планки на OKX/Bybit (100мс) с крупной WS-стенкой делает 1 быструю перепроверку.
    Возвращает (side, price, limit_price, mark_price, volume_24h_usd, wall_usd, imbalance_ratio) или None.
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
    eff_ws_bid_usd = ws_bid_usd if ws_bid_usd > 0 else ws_wall_usd
    eff_ws_ask_usd = ws_ask_usd if ws_ask_usd > 0 else ws_wall_usd
    need_depth = not (ws_bid > 0 and ws_ask > 0 and max(eff_ws_bid_usd, eff_ws_ask_usd) >= UPTICK_MIN_WALL_USD)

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
            live_bid_usd = eff_ws_bid_usd
            live_ask_usd = eff_ws_ask_usd

        live_mark = _safe_float(prem_data.get("markPrice"))
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult

    elif exchange == "Bybit":
        lim_url = f"https://api.bybit.com/v5/market/price-limit?category=linear&symbol={symbol}"
        ob_url = f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={symbol}&limit=15"
        need_lim = _retry or not (prefetched_upper > 0 and prefetched_lower > 0)

        lim_data: Optional[Any] = None
        ob_data: Optional[Any] = None
        if need_lim and (need_depth or _retry):
            lim_data, ob_data = await asyncio.gather(
                _fetch_json(session, lim_url),
                _fetch_json(session, ob_url),
            )
        elif need_lim:
            lim_data = await _fetch_json(session, lim_url)
        elif need_depth or _retry:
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

        if need_depth or _retry:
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
            live_bid_usd = eff_ws_bid_usd
            live_ask_usd = eff_ws_ask_usd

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
        if need_depth or _retry:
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
            live_bid_usd = eff_ws_bid_usd
            live_ask_usd = eff_ws_ask_usd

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
        if need_depth or _retry:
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
            live_bid_usd = eff_ws_bid_usd
            live_ask_usd = eff_ws_ask_usd

        tk_arr = tk_data.get("data") or []
        if not tk_arr or not isinstance(tk_arr[0], dict):
            return None
        live_mark = _safe_float(tk_arr[0].get("markPrice"), prefetched_mark)
        if live_mark <= 0 or live_bid <= 0 or live_ask <= 0:
            return None
        live_upper = live_mark * up_mult
        live_lower = live_mark * dn_mult
    else:
        return None

    hit = _detect_corridor_hit(
        best_bid=live_bid,
        best_ask=live_ask,
        upper_limit=live_upper,
        lower_limit=live_lower,
        tick_size=tick_size,
        touch_pct=UPTICK_TOUCH_PCT,
        max_spread_pct=UPTICK_MAX_SPREAD_PCT,
        bid_wall_usd=live_bid_usd,
        ask_wall_usd=live_ask_usd,
    )
    if hit is None:
        # Если на OKX/Bybit попали ровно в момент перестановки планки (раз в ~5с), а в WS была жирная стенка —
        # даём 150мс стакану переставиться на новую планку и перепроверяем 1 раз.
        if (
            not _retry
            and exchange in ("OKX", "Bybit")
            and max(eff_ws_bid_usd, eff_ws_ask_usd) >= UPTICK_WALL_LOCK_MIN_USD
        ):
            await asyncio.sleep(0.15)
            return await verify_live_corridor(
                session=session,
                exchange=exchange,
                symbol=symbol,
                rest_base=rest_base,
                up_mult=up_mult,
                dn_mult=dn_mult,
                tick_size=tick_size,
                okx_inst_id=okx_inst_id,
                okx_ct_val=okx_ct_val,
                fallback_vol24h=fallback_vol24h,
                ws_bid=ws_bid,
                ws_ask=ws_ask,
                ws_wall_usd=ws_wall_usd,
                ws_bid_usd=ws_bid_usd,
                ws_ask_usd=ws_ask_usd,
                prefetched_upper=0.0,
                prefetched_lower=0.0,
                prefetched_mark=prefetched_mark,
                _retry=True,
            )
        return None

    side, limit_px, ref_px = hit
    bid_w, ask_w = _calc_corridor_wall_sides(
        bids=bids,
        asks=asks,
        limit_price=limit_px,
        ct_val=ct_val_for_wall,
        band_pct=UPTICK_WALL_BAND_PCT,
    )
    if bid_w <= 0 and ask_w <= 0:
        bid_w = round(live_bid_usd, 2)
        ask_w = round(live_ask_usd, 2)

    if side == UptickSide.LONG:
        block_wall = bid_w if bid_w > 0 else ask_w
        opp_wall = ask_w
    else:
        block_wall = ask_w if ask_w > 0 else bid_w
        opp_wall = bid_w

    wall_usd = round(max(block_wall, bid_w, ask_w), 2)
    if wall_usd < UPTICK_MIN_WALL_USD:
        return None

    imbalance_ratio = round(block_wall / max(opp_wall, 1.0), 1) if block_wall > 0 else 0.0
    return side, ref_px, limit_px, live_mark, live_vol, wall_usd, imbalance_ratio


# ==================== ДВИЖОК АПТИКОВ ====================

class UptickEngine:
    """
    Движок детекции Аптиков по ценовому коридору биржи с живой сверкой
    актуальной планки и реальной плотности в стакане.
    """

    def __init__(self, on_uptick: Callable[[UptickEvent], Any]) -> None:
        self.on_uptick = on_uptick
        # (exchange, symbol) -> (side, ts, vol24h, wall_usd)
        self._active: Dict[Tuple[str, str], Tuple[UptickSide, float, float, float]] = {}
        # (exchange, symbol, side) -> last_alert_ts
        self._cooldown: Dict[Tuple[str, str, UptickSide], float] = {}
        # (exchange, symbol, side) -> last_pre_alert_ts (отдельный кулдаун раннего подлёта)
        self._pre_cooldown: Dict[Tuple[str, str, UptickSide], float] = {}
        # (exchange, symbol, side) -> список ступенек [(ts, limit_price, wall_usd)] для детекции перестановки плотности
        self._steps: Dict[Tuple[str, str, UptickSide], List[Tuple[float, float, float]]] = {}
        # (exchange, symbol, side) -> ts последнего уведомления о перестановке плотности
        self._step_notified: Dict[Tuple[str, str, UptickSide], float] = {}
        # (exchange, symbol) -> last_verify_ts (ограничивает частоту REST-сверок)
        self._last_verify: Dict[Tuple[str, str], float] = {}
        self._in_flight: Set[Tuple[str, str]] = set()

    async def evaluate_approach(
        self,
        exchange: str,
        symbol: str,
        best_bid: float,
        best_ask: float,
        upper_limit: float,
        lower_limit: float,
        mark_price: float,
        volume_24h_usd: float,
        ws_bid_usd: float = 0.0,
        ws_ask_usd: float = 0.0,
        limit_age_sec: float = 0.0,
    ) -> None:
        """
        Мгновенный ранний детектор (0мс, без REST):
        срабатывает ЗАРАНЕЕ, когда цена прошла >= 85% пути от markPrice до планки биржи,
        чтобы успеть открыть стакан за 1–5 секунд до упора в планку.
        """
        if limit_age_sec > UPTICK_FASTPATH_MAX_AGE_SEC or is_blacklisted_symbol(symbol):
            return
        if best_bid <= 0 or best_ask <= 0 or mark_price <= 0 or best_bid > best_ask:
            return

        now = time.time()
        side: Optional[UptickSide] = None
        limit_px = 0.0
        ref_px = 0.0
        progress = 0.0
        wall_usd = 0.0
        imbalance_ratio = 0.0

        # Проверяем подлёт к верхней планке (LONG)
        if upper_limit > mark_price:
            corridor_up_pct = (upper_limit - mark_price) / mark_price * 100.0
            if corridor_up_pct >= UPTICK_PRE_MIN_CORRIDOR_PCT and best_ask > mark_price:
                prog_up = (best_ask - mark_price) / (upper_limit - mark_price)
                if UPTICK_PRE_PROGRESS_MIN <= prog_up < 0.999:
                    side = UptickSide.LONG
                    limit_px = upper_limit
                    ref_px = best_bid
                    progress = min(99.9, prog_up * 100.0)
                    wall_usd = round(max(ws_bid_usd, ws_ask_usd), 2)
                    imbalance_ratio = round(ws_bid_usd / max(ws_ask_usd, 1.0), 1) if ws_bid_usd > 0 else 0.0

        # Проверяем подлёт к нижней планке (SHORT)
        if side is None and 0.0 < lower_limit < mark_price:
            corridor_dn_pct = (mark_price - lower_limit) / mark_price * 100.0
            if corridor_dn_pct >= UPTICK_PRE_MIN_CORRIDOR_PCT and best_bid < mark_price:
                prog_dn = (mark_price - best_bid) / (mark_price - lower_limit)
                if UPTICK_PRE_PROGRESS_MIN <= prog_dn < 0.999:
                    side = UptickSide.SHORT
                    limit_px = lower_limit
                    ref_px = best_ask
                    progress = min(99.9, prog_dn * 100.0)
                    wall_usd = round(max(ws_bid_usd, ws_ask_usd), 2)
                    imbalance_ratio = round(ws_ask_usd / max(ws_bid_usd, 1.0), 1) if ws_ask_usd > 0 else 0.0

        if side is None or wall_usd < UPTICK_PRE_MIN_WALL_USD:
            return

        cd_key = (exchange, symbol, side)
        # Если основной аптик уже недавно приходил или раннее предупреждение уже было — не дублируем
        if (now - self._cooldown.get(cd_key, 0.0)) < UPTICK_COOLDOWN_SEC:
            return
        if (now - self._pre_cooldown.get(cd_key, 0.0)) < UPTICK_PRE_COOLDOWN_SEC:
            return

        self._pre_cooldown[cd_key] = now
        ev = UptickEvent(
            exchange=exchange,
            symbol=symbol,
            side=side,
            price=ref_px,
            limit_price=limit_px,
            mark_price=mark_price,
            volume_24h_usd=volume_24h_usd,
            wall_usd=wall_usd,
            timestamp_utc=datetime.now(timezone.utc).strftime("%H:%M:%S"),
            imbalance_ratio=imbalance_ratio,
            step_count=1,
            step_pct=0.0,
            is_pre_alert=True,
            corridor_pct=round(progress, 1),
        )
        await self.on_uptick(ev)

    def _record_wall_step(
        self,
        exchange: str,
        symbol: str,
        side: UptickSide,
        limit_price: float,
        wall_usd: float,
        now: float,
    ) -> Tuple[int, float]:
        """
        Отслеживает перестановку плотности вслед за сдвигом планки (лесенка).
        Возвращает (step_count, last_step_pct).
        """
        skey = (exchange, symbol, side)
        cutoff = now - UPTICK_STEP_WINDOW_SEC
        hist = [item for item in self._steps.get(skey, []) if item[0] >= cutoff]

        step_pct = 0.0
        if not hist:
            hist.append((now, limit_price, wall_usd))
        else:
            _, prev_lim, _ = hist[-1]
            if prev_lim > 0:
                move_pct = (limit_price - prev_lim) / prev_lim * 100.0
                moved_in_side = (
                    (side == UptickSide.LONG and move_pct >= UPTICK_STEP_MIN_MOVE_PCT)
                    or (side == UptickSide.SHORT and move_pct <= -UPTICK_STEP_MIN_MOVE_PCT)
                )
                if moved_in_side:
                    hist.append((now, limit_price, wall_usd))
                    step_pct = round(move_pct, 2)
                else:
                    # Обновляем время и максимальную плотность на текущей ступеньке
                    hist[-1] = (now, prev_lim, max(hist[-1][2], wall_usd))
                    if len(hist) >= 2 and hist[-2][1] > 0:
                        step_pct = round((hist[-1][1] - hist[-2][1]) / hist[-2][1] * 100.0, 2)

        self._steps[skey] = hist[-12:]
        return len(self._steps[skey]), step_pct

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
        ws_bid_usd: float = 0.0,
        ws_ask_usd: float = 0.0,
        prefetched_upper: float = 0.0,
        prefetched_lower: float = 0.0,
        prefetched_mark: float = 0.0,
        limit_age_sec: float = 999.0,
    ) -> None:
        if is_blacklisted_symbol(symbol):
            return
        if best_bid <= 0 or best_ask <= 0:
            return

        # Предварительная быстрая проверка по WebSocket перед живой сверкой
        pre_hit = _detect_corridor_hit(
            best_bid=best_bid,
            best_ask=best_ask,
            upper_limit=approx_upper,
            lower_limit=approx_lower,
            tick_size=tick_size,
            touch_pct=UPTICK_PREFILTER_PCT,
            max_spread_pct=UPTICK_MAX_SPREAD_PCT * 2.0,
            bid_wall_usd=ws_bid_usd,
            ask_wall_usd=ws_ask_usd,
        )
        if pre_hit is None:
            return

        key = (exchange, symbol)
        if key in self._in_flight:
            return

        now = time.time()
        pre_side = pre_hit[0]
        on_cd = (now - self._cooldown.get((exchange, symbol, pre_side), 0.0)) < UPTICK_COOLDOWN_SEC
        # На кулдауне проверяем раз в 2с (чтобы вовремя заметить перестановку плотности по ступенькам планки)
        min_gap = 2.0 if on_cd else 0.25
        if (now - self._last_verify.get(key, 0.0)) < min_gap:
            return

        # 0мс FAST-PATH: если WS-планка свежая (<= 2.5с) и прямо сейчас в WS-тике строгое касание + стенка >= $2.5k,
        # шлём алерт МГНОВЕННО без ожидания REST-запроса!
        verified: Optional[Tuple[UptickSide, float, float, float, float, float, float]] = None
        if limit_age_sec <= UPTICK_FASTPATH_MAX_AGE_SEC:
            strict_ws_hit = _detect_corridor_hit(
                best_bid=best_bid,
                best_ask=best_ask,
                upper_limit=approx_upper,
                lower_limit=approx_lower,
                tick_size=tick_size,
                touch_pct=UPTICK_TOUCH_PCT,
                max_spread_pct=UPTICK_MAX_SPREAD_PCT,
                bid_wall_usd=ws_bid_usd,
                ask_wall_usd=ws_ask_usd,
            )
            if strict_ws_hit is not None:
                f_side, f_lim, f_ref = strict_ws_hit
                f_block = ws_bid_usd if f_side == UptickSide.LONG else ws_ask_usd
                f_opp = ws_ask_usd if f_side == UptickSide.LONG else ws_bid_usd
                f_wall = round(max(f_block, ws_bid_usd, ws_ask_usd, ws_wall_usd), 2)
                if f_wall >= UPTICK_MIN_WALL_USD:
                    f_imb = round(f_block / max(f_opp, 1.0), 1) if f_block > 0 else 0.0
                    f_mark = prefetched_mark if prefetched_mark > 0 else ((best_bid + best_ask) / 2.0)
                    verified = (f_side, f_ref, f_lim, f_mark, volume_24h_usd, f_wall, f_imb)

        if verified is None:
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
                    ws_bid_usd=ws_bid_usd,
                    ws_ask_usd=ws_ask_usd,
                    prefetched_upper=prefetched_upper,
                    prefetched_lower=prefetched_lower,
                    prefetched_mark=prefetched_mark,
                )
            finally:
                self._in_flight.discard(key)
        else:
            self._last_verify[key] = now

        if verified is None:
            return

        side, live_price, live_limit, live_mark, live_vol, wall_usd, imbalance_ratio = verified
        now = time.time()
        self._active[key] = (side, now, live_vol, wall_usd)
        cd_key = (exchange, symbol, side)
        step_count, step_pct = self._record_wall_step(exchange, symbol, side, live_limit, wall_usd, now)

        cd_elapsed = now - self._cooldown.get(cd_key, 0.0)
        is_fresh_alert = cd_elapsed >= UPTICK_COOLDOWN_SEC
        # Если плотность реально переставили на новую ступеньку планки (>= 2 раз) — шлём 1 доп. сигнал о каскаде
        is_step_cascade_alert = (
            not is_fresh_alert
            and step_count >= 2
            and (now - self._step_notified.get(cd_key, 0.0)) >= UPTICK_COOLDOWN_SEC
        )

        if is_fresh_alert or is_step_cascade_alert:
            if is_fresh_alert:
                self._cooldown[cd_key] = now
            if is_step_cascade_alert:
                self._step_notified[cd_key] = now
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
                imbalance_ratio=imbalance_ratio,
                step_count=step_count,
                step_pct=step_pct,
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
    mark_price_ts: Dict[str, float] = {}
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
                            mp_age = time.time() - mark_price_ts.get(sym, 0.0)
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_bid_u = bid * _safe_float(d.get("B"))
                                ws_ask_u = ask * _safe_float(d.get("A"))
                                ws_wall = max(ws_bid_u, ws_ask_u)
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
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        prefetched_mark=mp,
                                        limit_age_sec=mp_age,
                                    )
                                )
                            elif (
                                mp_age <= UPTICK_FASTPATH_MAX_AGE_SEC
                                and (
                                    ask >= mp + (upper - mp) * UPTICK_PRE_PROGRESS_MIN
                                    or bid <= mp - (mp - lower) * UPTICK_PRE_PROGRESS_MIN
                                )
                            ):
                                ws_bid_u = bid * _safe_float(d.get("B"))
                                ws_ask_u = ask * _safe_float(d.get("A"))
                                asyncio.create_task(
                                    uptick_eng.evaluate_approach(
                                        exchange=exchange_name,
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        upper_limit=upper,
                                        lower_limit=lower,
                                        mark_price=mp,
                                        volume_24h_usd=volumes_24h.get(sym, 0.0),
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        limit_age_sec=mp_age,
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
                        + [s for s, _ in allowed_crypto[:120]]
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
                            mp_age = time.time() - mark_price_ts.get(sym, 0.0)
                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_bid_u = bid * _safe_float(d.get("B"))
                                ws_ask_u = ask * _safe_float(d.get("A"))
                                ws_wall = max(ws_bid_u, ws_ask_u)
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
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        prefetched_mark=mp,
                                        limit_age_sec=mp_age,
                                    )
                                )
                            elif (
                                mp_age <= UPTICK_FASTPATH_MAX_AGE_SEC
                                and (
                                    ask >= mp + (upper - mp) * UPTICK_PRE_PROGRESS_MIN
                                    or bid <= mp - (mp - lower) * UPTICK_PRE_PROGRESS_MIN
                                )
                            ):
                                ws_bid_u = bid * _safe_float(d.get("B"))
                                ws_ask_u = ask * _safe_float(d.get("A"))
                                asyncio.create_task(
                                    uptick_eng.evaluate_approach(
                                        exchange=exchange_name,
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        upper_limit=upper,
                                        lower_limit=lower,
                                        mark_price=mp,
                                        volume_24h_usd=volumes_24h.get(sym, 0.0),
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        limit_age_sec=mp_age,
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
                            mp_now = time.time()
                            for it in items:
                                sym = it.get("s")
                                mp = _safe_float(it.get("p"))
                                if sym and mp > 0:
                                    mark_prices[sym] = mp
                                    mark_price_ts[sym] = mp_now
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
                ws_bid_u = bid * st["bid_sz"]
                ws_ask_u = ask * st["ask_sz"]
                ws_wall = max(ws_bid_u, ws_ask_u)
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
                    ws_bid_usd=ws_bid_u,
                    ws_ask_usd=ws_ask_u,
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
            now_ms = int(time.time() * 1000)
            fresh_cutoff_ms = now_ms - 14 * 86400 * 1000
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
                    launch_ms = int(_safe_float(it.get("launchTime")))
                    if launch_ms >= fresh_cutoff_ms and sym.endswith("USDT") and not is_blacklisted_symbol(sym):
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
                    if vol >= 25_000 or sym in fresh_bybit:
                        crypto_list.append((sym, vol))

            crypto_list.sort(key=lambda x: x[1], reverse=True)
            symbols = list(dict.fromkeys(tradfi_list + list(fresh_bybit) + [x[0] for x in crypto_list[:220]]))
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
                        if time.time() - started > 600:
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
                        min_dev = 0.25 if sym in tradfi_bybit else 0.60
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
                            lim_age = now - cached[2]
                            if ask >= up * (1.0 - pre_tol) or bid <= dn * (1.0 + pre_tol):
                                ws_bid_u = bid * st["bid_sz"]
                                ws_ask_u = ask * st["ask_sz"]
                                ws_wall = max(ws_bid_u, ws_ask_u)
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
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        prefetched_mark=mp,
                                        limit_age_sec=lim_age,
                                    )
                                )
                            elif (
                                lim_age <= UPTICK_FASTPATH_MAX_AGE_SEC
                                and (
                                    (up > mp and ask >= mp + (up - mp) * UPTICK_PRE_PROGRESS_MIN)
                                    or (0.0 < dn < mp and bid <= mp - (mp - dn) * UPTICK_PRE_PROGRESS_MIN)
                                )
                            ):
                                ws_bid_u = bid * st["bid_sz"]
                                ws_ask_u = ask * st["ask_sz"]
                                asyncio.create_task(
                                    uptick_eng.evaluate_approach(
                                        exchange="Bybit",
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        upper_limit=up,
                                        lower_limit=dn,
                                        mark_price=mp,
                                        volume_24h_usd=st["vol"],
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        limit_age_sec=lim_age,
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
    Сверхбыстрый WebSocket-сканер аптиков для OKX SWAP:
    - Подписывается на потиковый канал bbo-tbt (10мс!) + price-limit (buyLmt/sellLmt) + mark-price.
    - При свежей WS-планке и стенке >= $2.5k шлёт алерт за 0мс без ожидания REST.
    - Заранее ловит подлёт к планке (85%+ коридора от markPrice).
    """
    ws_url = "wss://ws.okx.com:8443/ws/v5/public"
    ct_vals: Dict[str, float] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}
    # iid -> (buyLmt, sellLmt, ts)
    ws_limits: Dict[str, Tuple[float, float, float]] = {}

    while True:
        try:
            tradfi_okx: Set[str] = set()
            fresh_okx: Set[str] = set()
            now_ms_okx = int(time.time() * 1000)
            fresh_cutoff_okx = now_ms_okx - 14 * 86400 * 1000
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
                list_ms = int(_safe_float(it.get("listTime")))
                if list_ms >= fresh_cutoff_okx and iid.endswith("-USDT-SWAP") and not is_blacklisted_symbol(iid):
                    fresh_okx.add(iid)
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
                if vol_usd >= 10_000 or iid in fresh_okx:
                    crypto_items.append((iid, vol_usd))

            crypto_items.sort(key=lambda x: x[1], reverse=True)
            inst_ids = list(dict.fromkeys(tradfi_ids + list(fresh_okx) + [x[0] for x in crypto_items[:180]]))
            if not inst_ids:
                await asyncio.sleep(15)
                continue

            started = time.time()
            pre_tol = UPTICK_PREFILTER_PCT / 100.0
            async with session.ws_connect(ws_url, heartbeat=20, timeout=15) as ws:
                for i in range(0, len(inst_ids), 15):
                    chunk = inst_ids[i : i + 15]
                    args = []
                    for iid in chunk:
                        args.append({"channel": "bbo-tbt", "instId": iid})
                        args.append({"channel": "mark-price", "instId": iid})
                        args.append({"channel": "price-limit", "instId": iid})
                    await ws.send_json({"op": "subscribe", "args": args})
                    await asyncio.sleep(0.15)
                logger.info(
                    "[OKX Uptick WS] Подписан на %s пар (bbo-tbt 10мс + price-limit, TradFi: %s)",
                    len(inst_ids),
                    len(tradfi_ids),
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
                        if time.time() - started > 600:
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
                                ws_limits[iid] = (up, dn, time.time())
                        elif ch == "mark-price":
                            mp = _safe_float(d.get("markPx"))
                            if mp > 0:
                                mark_prices[iid] = mp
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
                            up, dn, lim_ts = lim
                            lim_age = time.time() - lim_ts
                            mp = mark_prices.get(iid, 0.0)
                            ct_v = ct_vals.get(iid, 1.0)
                            ws_bid_u = bid * bid_sz * ct_v
                            ws_ask_u = ask * ask_sz * ct_v
                            sym_clean = iid.replace("-USDT-SWAP", "USDT").replace("-USDC-SWAP", "USDC")
                            vol_usd = vol_24h_map.get(iid, 0.0)

                            if ask >= up * (1.0 - pre_tol) or bid <= dn * (1.0 + pre_tol):
                                ws_wall = max(ws_bid_u, ws_ask_u)
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange="OKX",
                                        symbol=sym_clean,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=up,
                                        approx_lower=dn,
                                        volume_24h_usd=vol_usd,
                                        tick_size=tick_sizes.get(iid, 0.0),
                                        okx_inst_id=iid,
                                        okx_ct_val=ct_v,
                                        ws_wall_usd=ws_wall,
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        prefetched_mark=mp if mp > 0 else bid,
                                        limit_age_sec=lim_age,
                                    )
                                )
                            elif (
                                mp > 0
                                and lim_age <= UPTICK_FASTPATH_MAX_AGE_SEC
                                and (
                                    (up > mp and ask >= mp + (up - mp) * UPTICK_PRE_PROGRESS_MIN)
                                    or (0.0 < dn < mp and bid <= mp - (mp - dn) * UPTICK_PRE_PROGRESS_MIN)
                                )
                            ):
                                asyncio.create_task(
                                    uptick_eng.evaluate_approach(
                                        exchange="OKX",
                                        symbol=sym_clean,
                                        best_bid=bid,
                                        best_ask=ask,
                                        upper_limit=up,
                                        lower_limit=dn,
                                        mark_price=mp,
                                        volume_24h_usd=vol_usd,
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        limit_age_sec=lim_age,
                                    )
                                )
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[OKX Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


async def bitget_uptick_ws(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> None:
    """
    Сверхбыстрый WebSocket-сканер аптиков для Bitget USDT-FUTURES:
    - Загружает официальные buyLimitPriceRatio / sellLimitPriceRatio из /api/v2/mix/market/contracts.
    - Подписывается на books1 (20мс реалтайм BBO) + ticker (markPrice, usdtVolume).
    - Работает через 0мс Fast-Path и ранний детектор подлёта к планке (85%+ коридора).
    """
    ws_url = "wss://ws.bitget.com/v2/ws/public"
    multipliers: Dict[str, Tuple[float, float]] = {}
    tick_sizes: Dict[str, float] = {}
    mark_prices: Dict[str, float] = {}
    mark_price_ts: Dict[str, float] = {}
    vol_24h_map: Dict[str, float] = {}

    while True:
        try:
            tradfi_bg: Set[str] = set()
            fresh_bg: Set[str] = set()
            now_ms_bg = int(time.time() * 1000)
            fresh_cutoff_bg = now_ms_bg - 14 * 86400 * 1000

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
                up_m = 1.0 + buy_r
                dn_m = 1.0 - sell_r
                multipliers[sym] = (up_m, dn_m)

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

                open_ms = int(_safe_float(it.get("openTime") or it.get("launchTime")))
                if open_ms >= fresh_cutoff_bg and not is_blacklisted_symbol(sym):
                    fresh_bg.add(sym)

            tk_data = await _fetch_json(
                session,
                "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
                timeout_sec=10.0,
            )
            tradfi_syms: List[str] = []
            crypto_items: List[Tuple[str, float]] = []
            init_now = time.time()
            for it in (tk_data or {}).get("data") or []:
                sym = str(it.get("symbol") or "")
                if sym not in multipliers:
                    continue
                vol_usd = _safe_float(it.get("usdtVolume"))
                vol_24h_map[sym] = vol_usd
                mp = _safe_float(it.get("markPrice"))
                if mp > 0:
                    mark_prices[sym] = mp
                    mark_price_ts[sym] = init_now
                if sym in tradfi_bg or is_tradfi_uptick_symbol(sym):
                    tradfi_syms.append(sym)
                    continue
                if is_blacklisted_symbol(sym):
                    continue
                if vol_usd >= 10_000 or sym in fresh_bg:
                    crypto_items.append((sym, vol_usd))

            crypto_items.sort(key=lambda x: x[1], reverse=True)
            symbols = list(dict.fromkeys(tradfi_syms + list(fresh_bg) + [x[0] for x in crypto_items[:180]]))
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
                    "[Bitget Uptick WS] Подписан на %s пар (books1 + ticker, TradFi: %s)",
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
                        if time.time() - started > 600:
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
                                mark_price_ts[sym] = time.time()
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
                            mp_age = time.time() - mark_price_ts.get(sym, 0.0)
                            ws_bid_u = bid * bid_sz
                            ws_ask_u = ask * ask_sz
                            vol_usd = vol_24h_map.get(sym, 0.0)

                            if ask >= upper * (1.0 - pre_tol) or bid <= lower * (1.0 + pre_tol):
                                ws_wall = max(ws_bid_u, ws_ask_u)
                                asyncio.create_task(
                                    uptick_eng.evaluate_candidate(
                                        session=session,
                                        exchange="Bitget",
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        approx_upper=upper,
                                        approx_lower=lower,
                                        volume_24h_usd=vol_usd,
                                        tick_size=tick_sizes.get(sym, 0.0),
                                        up_mult=up_m,
                                        dn_mult=dn_m,
                                        ws_wall_usd=ws_wall,
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        prefetched_mark=mp,
                                        limit_age_sec=mp_age,
                                    )
                                )
                            elif (
                                mp_age <= UPTICK_FASTPATH_MAX_AGE_SEC
                                and (
                                    ask >= mp + (upper - mp) * UPTICK_PRE_PROGRESS_MIN
                                    or bid <= mp - (mp - lower) * UPTICK_PRE_PROGRESS_MIN
                                )
                            ):
                                asyncio.create_task(
                                    uptick_eng.evaluate_approach(
                                        exchange="Bitget",
                                        symbol=sym,
                                        best_bid=bid,
                                        best_ask=ask,
                                        upper_limit=upper,
                                        lower_limit=lower,
                                        mark_price=mp,
                                        volume_24h_usd=vol_usd,
                                        ws_bid_usd=ws_bid_u,
                                        ws_ask_usd=ws_ask_u,
                                        limit_age_sec=mp_age,
                                    )
                                )
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[Bitget Uptick WS] Переподключение через 5с: %s", exc)
            await asyncio.sleep(5)


def create_uptick_tasks(session: aiohttp.ClientSession, uptick_eng: UptickEngine) -> List[asyncio.Task[Any]]:
    """Запускает 5 независимых WebSocket-сканеров Аптиков (Binance, Bybit, OKX, Bitget, Aster)."""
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
    ]
