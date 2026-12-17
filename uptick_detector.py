"""
Главный файл запуска скринера:
- База данных (PostgreSQL / SQLite)
- Telegram Bot + Mini App + Tiger.Trade
- Discord Webhooks (отдельный модуль: discord_notifier.py)
- FastAPI сервер (включая /ping для UptimeRobot)

Логика Аптиков вынесена в отдельный модуль: upticks.py
Логика Покупаш / Продаваш вынесена в отдельный модуль: robots.py
"""

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import aiosqlite
import uvicorn
from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

from densities import (
    DEFAULT_EXCHANGE_THRESHOLDS,
    DEFAULT_MIN_DENSITY_USD,
    DensityEngine,
    DensityEvent,
    DensitySide,
    ZavalEngine,
    ZavalEvent,
    create_density_tasks,
    density_matches_user_config,
    format_duration_ru,
    is_zaval_symbol_blocked,
    normalize_density_config,
    normalize_zaval_config,
    zaval_matches_user_config,
)
from discord_notifier import (
    close_discord_session,
    get_env_density_webhook,
    get_env_webhooks,
    get_env_zaval_webhook,
    is_valid_discord_webhook,
    normalize_discord_config,
    resolve_webhook_url,
    send_density_discord,
    send_robot_discord,
    send_startup_discord,
    send_test_discord,
    send_uptick_discord,
    send_zaval_discord,
)
from exchange_menu import register_exchange_menu
from robots import (
    DEFAULT_MIN_ROBOT_USD,
    RobotEngine,
    RobotEvent,
    RobotSide,
    create_robot_tasks,
    is_robot_blacklisted_symbol,
    normalize_robot_config,
    refresh_tradfi_metadata,
    robot_matches_user_config,
)
from upticks import (
    DEFAULT_MIN_VOLUME,
    UPTICK_BYPASS_VOL_WALL_USD,
    UptickEngine,
    UptickEvent,
    UptickSide,
    create_uptick_tasks,
    extract_base_asset,
    is_blacklisted_symbol,
    normalize_uptick_config,
    uptick_matches_user_config,
)

try:
    import asyncpg  # type: ignore
except ImportError:
    asyncpg = None

# ==================== ЗАГРУЗКА .env И КОНФИГ ====================

def _load_dotenv_file() -> None:
    """Подхватывает переменные из локального .env (для удобного запуска на Termux / ПК)."""
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.isfile(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except Exception:
        pass


_load_dotenv_file()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("uptick_bot")

BOT_TOKEN = (os.getenv("BOT_TOKEN") or "").strip()
_RAILWAY_DOMAIN = (os.getenv("RAILWAY_PUBLIC_DOMAIN") or "").strip()
WEBAPP_URL = (os.getenv("WEBAPP_URL") or (f"https://{_RAILWAY_DOMAIN}/webapp" if _RAILWAY_DOMAIN else "")).strip()
DATABASE_URL = (os.getenv("DATABASE_URL") or "").strip()
SQLITE_PATH = os.getenv("SQLITE_PATH", "uptick_bot.db")


# ==================== ПОЛЬЗОВАТЕЛЬСКИЙ ЧЕРНЫЙ СПИСОК ====================

def parse_banned_coins(raw: Any) -> Dict[str, str]:
    """Парсит личный черный список пользователя: {'COIN': 'ALL'|'UPTICK'|'ROBOT'}."""
    if not raw:
        return {}
    if isinstance(raw, dict):
        data = raw
    elif isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            data = parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    else:
        return {}

    out: Dict[str, str] = {}
    for k, v in data.items():
        base = extract_base_asset(str(k))
        scope = str(v or "ALL").strip().upper()
        if scope not in ("ALL", "UPTICK", "ROBOT", "DENSITY"):
            scope = "ALL"
        if base:
            out[base] = scope
    return out


def is_coin_banned(base: str, banned_map: Dict[str, str], kind: str) -> bool:
    """Проверяет, скрыта ли монета пользователем для данного типа сигнала (UPTICK или ROBOT)."""
    if not base or not banned_map:
        return False
    scope = banned_map.get(base)
    if not scope:
        return False
    if scope == "ALL":
        return True
    return scope == kind


# ==================== БАЗА ДАННЫХ (PostgreSQL / SQLite) ====================

_pg_pool: Any = None
_use_pg: bool = False
_http_session: Optional[aiohttp.ClientSession] = None


def _to_pg_query(query: str) -> str:
    """Преобразует ?-плейсхолдеры в $1, $2... для asyncpg."""
    idx = 0
    out: List[str] = []
    for ch in query:
        if ch == "?":
            idx += 1
            out.append(f"${idx}")
        else:
            out.append(ch)
    return "".join(out)


async def init_db() -> None:
    """Инициализирует PostgreSQL (если указан DATABASE_URL) или локальную SQLite."""
    global _pg_pool, _use_pg
    if DATABASE_URL and asyncpg is not None:
        try:
            _pg_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
            async with _pg_pool.acquire() as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS users (
                        user_id BIGINT PRIMARY KEY,
                        min_volume DOUBLE PRECISION DEFAULT 500000,
                        banned_coins TEXT DEFAULT '{}',
                        enable_upticks INTEGER DEFAULT 1,
                        enable_robots INTEGER DEFAULT 1,
                        enable_densities INTEGER DEFAULT 1,
                        min_robot_usd DOUBLE PRECISION DEFAULT 25000,
                        robot_config TEXT DEFAULT '{}',
                        density_config TEXT DEFAULT '{}',
                        discord_config TEXT DEFAULT '{}'
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS upticks (
                        id SERIAL PRIMARY KEY,
                        utc_date TEXT NOT NULL,
                        utc_time TEXT NOT NULL,
                        exchange TEXT NOT NULL,
                        market TEXT DEFAULT 'Futures',
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,
                        price DOUBLE PRECISION,
                        limit_price DOUBLE PRECISION,
                        mark_price DOUBLE PRECISION,
                        volume_24h_usd DOUBLE PRECISION,
                        wall_usd DOUBLE PRECISION DEFAULT 0
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS robots (
                        id SERIAL PRIMARY KEY,
                        utc_date TEXT NOT NULL,
                        utc_time TEXT NOT NULL,
                        exchange TEXT NOT NULL,
                        market TEXT DEFAULT 'Futures',
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,
                        price DOUBLE PRECISION,
                        total_usd DOUBLE PRECISION,
                        prints_count INTEGER,
                        avg_print_usd DOUBLE PRECISION,
                        avg_interval_sec DOUBLE PRECISION,
                        dominance_pct DOUBLE PRECISION,
                        volume_24h_usd DOUBLE PRECISION
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS densities (
                        id SERIAL PRIMARY KEY,
                        utc_date TEXT NOT NULL,
                        utc_time TEXT NOT NULL,
                        exchange TEXT NOT NULL,
                        market TEXT DEFAULT 'Futures',
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,
                        wall_price DOUBLE PRECISION,
                        current_price DOUBLE PRECISION,
                        dist_pct DOUBLE PRECISION,
                        wall_usd DOUBLE PRECISION,
                        ratio DOUBLE PRECISION,
                        age_sec DOUBLE PRECISION,
                        volume_24h_usd DOUBLE PRECISION
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS exchange_density_settings (
                        exchange_id TEXT NOT NULL,
                        market_type TEXT NOT NULL DEFAULT '',
                        trading_pair TEXT NOT NULL DEFAULT '',
                        filter_type TEXT NOT NULL,
                        parameter_value TEXT NOT NULL,
                        PRIMARY KEY (exchange_id, market_type, trading_pair, filter_type)
                    )
                    """
                )
                for col_def in (
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS banned_coins TEXT DEFAULT '{}'",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS enable_upticks INTEGER DEFAULT 1",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS enable_robots INTEGER DEFAULT 1",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS enable_densities INTEGER DEFAULT 1",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS enable_zaval INTEGER DEFAULT 1",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS min_robot_usd DOUBLE PRECISION DEFAULT 25000",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS robot_config TEXT DEFAULT '{}'",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS uptick_config TEXT DEFAULT '{}'",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS density_config TEXT DEFAULT '{}'",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS zaval_config TEXT DEFAULT '{}'",
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS discord_config TEXT DEFAULT '{}'",
                    "ALTER TABLE upticks ADD COLUMN IF NOT EXISTS wall_usd DOUBLE PRECISION DEFAULT 0",
                    "ALTER TABLE densities ADD COLUMN IF NOT EXISTS market TEXT DEFAULT 'Futures'",
                    "CREATE INDEX IF NOT EXISTS idx_upticks_utc_date_id ON upticks (utc_date, id DESC)",
                    "CREATE INDEX IF NOT EXISTS idx_robots_utc_date_id ON robots (utc_date, id DESC)",
                    "CREATE INDEX IF NOT EXISTS idx_densities_utc_date_id ON densities (utc_date, id DESC)",
                ):
                    await conn.execute(col_def)
            _use_pg = True
            logger.info("База данных: PostgreSQL подключена.")
            return
        except Exception as exc:
            logger.warning("Ошибка PostgreSQL (%s) — переключаюсь на SQLite.", exc)
            _pg_pool = None
            _use_pg = False

    async with aiosqlite.connect(SQLITE_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                min_volume REAL DEFAULT 500000,
                banned_coins TEXT DEFAULT '{}',
                enable_upticks INTEGER DEFAULT 1,
                enable_robots INTEGER DEFAULT 1,
                enable_densities INTEGER DEFAULT 1,
                min_robot_usd REAL DEFAULT 25000,
                robot_config TEXT DEFAULT '{}',
                density_config TEXT DEFAULT '{}',
                discord_config TEXT DEFAULT '{}'
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS upticks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                utc_date TEXT NOT NULL,
                utc_time TEXT NOT NULL,
                exchange TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                price REAL,
                limit_price REAL,
                mark_price REAL,
                volume_24h_usd REAL,
                wall_usd REAL DEFAULT 0
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS robots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                utc_date TEXT NOT NULL,
                utc_time TEXT NOT NULL,
                exchange TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                price REAL,
                total_usd REAL,
                prints_count INTEGER,
                avg_print_usd REAL,
                avg_interval_sec REAL,
                dominance_pct REAL,
                volume_24h_usd REAL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS densities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                utc_date TEXT NOT NULL,
                utc_time TEXT NOT NULL,
                exchange TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                wall_price REAL,
                current_price REAL,
                dist_pct REAL,
                wall_usd REAL,
                ratio REAL,
                age_sec REAL,
                volume_24h_usd REAL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS exchange_density_settings (
                exchange_id TEXT NOT NULL,
                market_type TEXT NOT NULL DEFAULT '',
                trading_pair TEXT NOT NULL DEFAULT '',
                filter_type TEXT NOT NULL,
                parameter_value TEXT NOT NULL,
                PRIMARY KEY (exchange_id, market_type, trading_pair, filter_type)
            )
            """
        )
        cur = await db.execute("PRAGMA table_info(users)")
        cols = {row[1] for row in await cur.fetchall()}
        if "banned_coins" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN banned_coins TEXT DEFAULT '{}'")
        if "enable_upticks" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN enable_upticks INTEGER DEFAULT 1")
        if "enable_robots" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN enable_robots INTEGER DEFAULT 1")
        if "enable_densities" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN enable_densities INTEGER DEFAULT 1")
        if "enable_zaval" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN enable_zaval INTEGER DEFAULT 1")
        if "min_robot_usd" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN min_robot_usd REAL DEFAULT 25000")
        if "robot_config" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN robot_config TEXT DEFAULT '{}'")
        if "uptick_config" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN uptick_config TEXT DEFAULT '{}'")
        if "density_config" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN density_config TEXT DEFAULT '{}'")
        if "zaval_config" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN zaval_config TEXT DEFAULT '{}'")
        if "discord_config" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN discord_config TEXT DEFAULT '{}'")

        cur_up = await db.execute("PRAGMA table_info(upticks)")
        up_cols = {row[1] for row in await cur_up.fetchall()}
        if "wall_usd" not in up_cols:
            await db.execute("ALTER TABLE upticks ADD COLUMN wall_usd REAL DEFAULT 0")
        cur_den = await db.execute("PRAGMA table_info(densities)")
        den_cols = {row[1] for row in await cur_den.fetchall()}
        if "market" not in den_cols:
            await db.execute("ALTER TABLE densities ADD COLUMN market TEXT DEFAULT 'Futures'")
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("PRAGMA synchronous=NORMAL")
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_upticks_utc_date_id ON upticks (utc_date, id DESC)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_robots_utc_date_id ON robots (utc_date, id DESC)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_densities_utc_date_id ON densities (utc_date, id DESC)")
        await db.commit()
    logger.info("База данных: SQLite (%s) готова.", SQLITE_PATH)


async def db_execute(query: str, params: Tuple[Any, ...] = ()) -> None:
    """Выполняет INSERT/UPDATE/DDL запрос в активную БД."""
    if _use_pg and _pg_pool is not None:
        async with _pg_pool.acquire() as conn:
            await conn.execute(_to_pg_query(query), *params)
        return
    async with aiosqlite.connect(SQLITE_PATH, timeout=5.0) as db:
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute(query, params)
        await db.commit()


async def db_fetchone(query: str, params: Tuple[Any, ...] = ()) -> Optional[Dict[str, Any]]:
    """Возвращает одну строку запроса в виде словаря."""
    if _use_pg and _pg_pool is not None:
        async with _pg_pool.acquire() as conn:
            row = await conn.fetchrow(_to_pg_query(query), *params)
            return dict(row) if row is not None else None
    async with aiosqlite.connect(SQLITE_PATH, timeout=5.0) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        row = await cur.fetchone()
        return dict(row) if row is not None else None


async def db_fetchall(query: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
    """Возвращает все строки запроса в виде списка словарей."""
    if _use_pg and _pg_pool is not None:
        async with _pg_pool.acquire() as conn:
            rows = await conn.fetch(_to_pg_query(query), *params)
            return [dict(r) for r in rows]
    async with aiosqlite.connect(SQLITE_PATH, timeout=5.0) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        rows = await cur.fetchall()
        return [dict(r) for r in rows]


# ==================== TELEGRAM BOT ====================

bot: Optional[Bot] = Bot(token=BOT_TOKEN) if BOT_TOKEN else None
dp = Dispatcher()


def _build_main_keyboard() -> Optional[InlineKeyboardMarkup]:
    if not WEBAPP_URL:
        return None
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📊 Открыть Скринер (Mini App)", web_app=WebAppInfo(url=WEBAPP_URL))]
        ]
    )


async def _broadcast_messages(
    user_ids: List[int], text: str, reply_markup: Optional[InlineKeyboardMarkup] = None
) -> None:
    if bot is None or not user_ids:
        return

    async def _send_one(uid: int) -> None:
        try:
            await bot.send_message(uid, text, parse_mode="HTML", reply_markup=reply_markup)
        except Exception as exc:
            logger.debug("Ошибка отправки пользователю %s: %s", uid, exc)

    # Отправляем пачками по 20 пользователей параллельно (убирает последовательную задержку)
    for i in range(0, len(user_ids), 20):
        batch = user_ids[i : i + 20]
        await asyncio.gather(*(_send_one(uid) for uid in batch))
        if i + 20 < len(user_ids):
            await asyncio.sleep(0.05)


# Кэш пользователей в памяти (чтобы не тратить 50–250мс на чтение БД перед каждым алертом)
_users_cache: List[Dict[str, Any]] = []
_users_cache_ts: float = 0.0


def invalidate_users_cache() -> None:
    global _users_cache_ts
    _users_cache_ts = 0.0


async def get_cached_users(force: bool = False) -> List[Dict[str, Any]]:
    global _users_cache, _users_cache_ts
    now = time.time()
    if not force and _users_cache_ts > 0.0 and (now - _users_cache_ts) < 60.0:
        return _users_cache
    rows = await db_fetchall(
        "SELECT user_id, min_volume, min_robot_usd, uptick_config, robot_config, density_config, zaval_config, banned_coins, "
        "enable_upticks, enable_robots, enable_densities, enable_zaval, discord_config FROM users"
    )
    _users_cache = rows
    _users_cache_ts = now
    return rows


# Кэш для быстрого ответа /api/data и мгновенные SSE-пуши в Mini App
_api_cache: Dict[str, Any] = {"utc_date": "", "history": [], "robots": [], "densities": [], "ts": 0.0}
_sse_subscribers: List[asyncio.Queue[str]] = []


def _notify_sse(kind: str) -> None:
    """Мгновенно будит все открытые окна Mini App (озвучка + Tiger.Trade без 1-секундной задержки)."""
    if not _sse_subscribers:
        return
    msg = f"data: {json.dumps({'kind': kind})}\n\n"
    for q in list(_sse_subscribers):
        try:
            q.put_nowait(msg)
        except asyncio.QueueFull:
            pass


async def refresh_api_cache(force: bool = False) -> None:
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    now = time.time()
    if not force and _api_cache["utc_date"] == today_utc and (now - _api_cache["ts"]) < 0.8:
        return
    hist = await db_fetchall(
        "SELECT id, utc_time, exchange, symbol, side, price, limit_price, mark_price, volume_24h_usd, wall_usd "
        "FROM upticks WHERE utc_date = ? ORDER BY id DESC LIMIT 150",
        (today_utc,),
    )
    robs = await db_fetchall(
        "SELECT id, utc_time, exchange, symbol, side, price, total_usd, prints_count, "
        "avg_print_usd, avg_interval_sec, dominance_pct, volume_24h_usd "
        "FROM robots WHERE utc_date = ? ORDER BY id DESC LIMIT 150",
        (today_utc,),
    )
    dens = await db_fetchall(
        "SELECT id, utc_time, exchange, market, symbol, side, wall_price, current_price, dist_pct, "
        "wall_usd, ratio, age_sec, volume_24h_usd "
        "FROM densities WHERE utc_date = ? ORDER BY id DESC LIMIT 150",
        (today_utc,),
    )
    _api_cache["utc_date"] = today_utc
    _api_cache["history"] = hist
    _api_cache["robots"] = robs
    _api_cache["densities"] = dens
    _api_cache["ts"] = now


def _fmt_qty_short(qty: float) -> str:
    if qty >= 1_000_000:
        return f"{qty / 1_000_000:.2f}M"
    if qty >= 1_000:
        return f"{qty / 1_000:.1f}K"
    return f"{qty:,.0f}"


async def handle_uptick_event(event: UptickEvent) -> None:
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    emoji = "🟢" if event.side == UptickSide.LONG else "🔴"
    wall_qty = (event.wall_usd / event.price) if event.price > 0 else 0.0
    qty_txt = f" (~{_fmt_qty_short(wall_qty)} монет)" if wall_qty > 0 else ""
    text = (
        f"🚨 <b>ЕБАТЬ АПТИК | {event.exchange}</b>\n"
        f"Монета: <code>{event.symbol}</code> — {emoji} <b>{event.side.value}</b>\n"
        f"Цена: <code>{event.price:g}</code>\n"
        f"🧱 Плотность (вставляет): <b>${event.wall_usd:,.0f}</b>{qty_txt}\n"
        f"Оборот 24ч: <b>${event.volume_24h_usd:,.0f}</b> | {event.timestamp_utc} UTC"
    )

    # 1) Сразу берём пользователей из RAM-кэша (0мс) и МГНОВЕННО шлём в Discord и Telegram до записи в БД
    users = await get_cached_users()
    base = extract_base_asset(event.symbol)
    bypass_vol = event.wall_usd >= UPTICK_BYPASS_VOL_WALL_USD
    target_ids: List[int] = []
    discord_urls: List[str] = []
    for u in users:
        uid = int(u["user_id"])
        if uid <= 0:
            continue
        if int(u.get("enable_upticks") if u.get("enable_upticks") is not None else 1) == 0:
            continue
        banned_map = parse_banned_coins(u.get("banned_coins"))
        if is_coin_banned(base, banned_map, "UPTICK"):
            continue
        ucfg = normalize_uptick_config(u.get("uptick_config"), fallback_min_vol=u.get("min_volume"))
        if uptick_matches_user_config(event.exchange, event.side.value, event.wall_usd, event.volume_24h_usd, ucfg):
            target_ids.append(uid)
            dcfg = normalize_discord_config(u.get("discord_config"))
            wurl = resolve_webhook_url(dcfg, "UPTICK")
            if wurl and wurl not in discord_urls:
                discord_urls.append(wurl)

    # Гарантируем отправку в Discord Webhook из .env / окружения при прохождении базового объёма или жирной стенки
    if bypass_vol or event.volume_24h_usd >= DEFAULT_MIN_VOLUME:
        env_up, _ = get_env_webhooks()
        if env_up and env_up not in discord_urls:
            discord_urls.append(env_up)

    for wurl in discord_urls:
        asyncio.create_task(send_uptick_discord(wurl, event))
    if target_ids:
        asyncio.create_task(_broadcast_messages(target_ids, text, _build_main_keyboard()))

    # 2) Запись в БД уже после старта отправки алертов (не тормозит уведомления)
    await db_execute(
        "INSERT INTO upticks (utc_date, utc_time, exchange, symbol, side, price, limit_price, "
        "mark_price, volume_24h_usd, wall_usd) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            today_utc,
            event.timestamp_utc,
            event.exchange,
            event.symbol,
            event.side.value,
            event.price,
            event.limit_price,
            event.mark_price,
            event.volume_24h_usd,
            event.wall_usd,
        ),
    )
    _api_cache["ts"] = 0.0
    _notify_sse("UPTICK")


async def handle_robot_event(event: RobotEvent) -> None:
    if is_robot_blacklisted_symbol(event.symbol, event.exchange):
        return
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    is_buyer = event.side == RobotSide.BUY
    label = "ПОДТВЕРЖДЁННЫЙ ПОКУПАШ" if is_buyer else "ПОДТВЕРЖДЁННЫЙ ПРОДАВАШ"
    emoji = "🟢" if is_buyer else "🔴"
    status = (event.event_status or "CONFIRMED").upper()
    status_ru = {"CONFIRMED": "ПОДТВЕРЖДЁН", "ACCELERATING": "УСКОРЕНИЕ", "TERMINATED": "ЗАВЕРШЁН"}.get(status, status)
    market_ru = "СПОТ" if str(event.market_type).upper() == "SPOT" else "ФЬЮЧЕРСЫ"
    text = (
        f"🤖 <b>{label} [{status_ru}] | {event.exchange} ({market_ru})</b>\n"
        f"Пара: <code>{event.symbol}</code> | ID: <code>{event.event_id}</code>\n"
        f"{emoji} Агрессивный объём (60с): <b>${event.total_usd:,.0f}</b> | Дельта: <b>${event.delta_usd:+,.0f}</b> | Ускор.: <b>{event.volume_acceleration:.2f}x</b>\n"
        f"Исполнений: <b>{event.prints_count}</b> (~${event.avg_print_usd:,.0f}) · <b>{event.execution_frequency_per_min:.1f}/мин</b>\n"
        f"Аномалия: <b>{event.statistical_anomaly_score:.2f}</b> (q={event.fdr_q_value:.4f}) | Уверенность: <b>{event.confidence*100:.1f}%</b>\n"
        f"Цена: <code>{event.price:g}</code> ({event.price_impact_pct:+.3f}%) | {event.absorption_status}\n"
        f"{event.explanation}"
    )

    # 1) Берём пользователей из RAM-кэша и сразу запускаем рассылку до записи в БД
    users = await get_cached_users()
    base = extract_base_asset(event.symbol)
    target_ids: List[int] = []
    discord_urls: List[str] = []
    for u in users:
        uid = int(u["user_id"])
        if uid <= 0:
            continue
        if int(u.get("enable_robots") if u.get("enable_robots") is not None else 1) == 0:
            continue
        banned_map = parse_banned_coins(u.get("banned_coins"))
        if is_coin_banned(base, banned_map, "ROBOT"):
            continue
        rcfg = normalize_robot_config(u.get("robot_config"), fallback_min_total=u.get("min_robot_usd"))
        if robot_matches_user_config(
            event.exchange,
            event.side.value,
            event.total_usd,
            event.prints_count,
            event.avg_print_usd,
            event.avg_interval_sec,
            event.dominance_pct,
            event.volume_24h_usd,
            rcfg,
            event_status=status,
        ):
            target_ids.append(uid)
            dcfg = normalize_discord_config(u.get("discord_config"))
            wurl = resolve_webhook_url(dcfg, "ROBOT")
            if wurl and wurl not in discord_urls:
                discord_urls.append(wurl)

    # Гарантируем отправку в Discord Webhook из .env / окружения
    if robot_matches_user_config(
        event.exchange,
        event.side.value,
        event.total_usd,
        event.prints_count,
        event.avg_print_usd,
        event.avg_interval_sec,
        event.dominance_pct,
        event.volume_24h_usd,
        robot_engine.config,
        event_status=status,
    ):
        _, env_rob = get_env_webhooks()
        if env_rob and env_rob not in discord_urls:
            discord_urls.append(env_rob)

    for wurl in discord_urls:
        asyncio.create_task(send_robot_discord(wurl, event))
    if target_ids:
        asyncio.create_task(_broadcast_messages(target_ids, text, _build_main_keyboard()))

    # 2) Запись в БД после старта отправки алертов
    await db_execute(
        "INSERT INTO robots (utc_date, utc_time, exchange, symbol, side, price, total_usd, "
        "prints_count, avg_print_usd, avg_interval_sec, dominance_pct, volume_24h_usd) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            today_utc,
            event.timestamp_utc,
            event.exchange,
            event.symbol,
            event.side.value,
            event.price,
            event.total_usd,
            event.prints_count,
            event.avg_print_usd,
            event.avg_interval_sec,
            event.dominance_pct,
            event.volume_24h_usd,
        ),
    )
    _api_cache["ts"] = 0.0
    _notify_sse("ROBOT")


async def handle_density_event(event: DensityEvent) -> None:
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    is_bid = event.side == DensitySide.BID
    emoji = "🟢" if is_bid else "🔴"
    side_ru = "BID (Поддержка)" if is_bid else "ASK (Сопротивление)"
    age_txt = format_duration_ru(event.age_sec)
    header = (
        f"🔁 <b>ПЛОТНОСТЬ ВСЁ ЕЩЁ СТОИТ ({age_txt}) | {event.exchange} {event.market}</b>"
        if event.is_repeat
        else f"🧱 <b>ПЛОТНОСТЬ | {event.exchange} {event.market}</b>"
    )
    text = (
        f"{header}\n"
        f"Монета: <code>{event.symbol}</code> — {emoji} <b>{side_ru}</b>\n"
        f"Объём стенки: <b>${event.wall_usd:,.0f}</b> (×{event.ratio:g} к стакану)\n"
        f"Цена плотности: <code>{event.wall_price:g}</code> | Тек. цена: <code>{event.current_price:g}</code>\n"
        f"🎯 Осталось до плотности: <b>{event.dist_pct:g}%</b> · стоит <b>{age_txt}</b>\n"
        f"Оборот 24ч: <b>${event.volume_24h_usd:,.0f}</b> | {event.timestamp_utc} UTC"
    )

    users = await get_cached_users()
    base = extract_base_asset(event.symbol)
    target_ids: List[int] = []
    discord_urls: List[str] = []
    for u in users:
        uid = int(u["user_id"])
        if uid <= 0:
            continue
        if int(u.get("enable_densities") if u.get("enable_densities") is not None else 1) == 0:
            continue
        banned_map = parse_banned_coins(u.get("banned_coins"))
        if is_coin_banned(base, banned_map, "DENSITY"):
            continue
        dcfg_u = normalize_density_config(u.get("density_config"))
        if density_matches_user_config(
            event.exchange,
            event.side.value,
            event.wall_usd,
            event.dist_pct,
            event.age_sec,
            event.ratio,
            event.volume_24h_usd,
            dcfg_u,
            market=event.market,
            symbol=event.symbol,
        ):
            target_ids.append(uid)
            disc_cfg = normalize_discord_config(u.get("discord_config"))
            wurl = resolve_webhook_url(disc_cfg, "DENSITY")
            if wurl and wurl not in discord_urls:
                discord_urls.append(wurl)

    if density_matches_user_config(
        event.exchange,
        event.side.value,
        event.wall_usd,
        event.dist_pct,
        event.age_sec,
        event.ratio,
        event.volume_24h_usd,
        density_engine.config,
        market=event.market,
        symbol=event.symbol,
    ):
        env_den = get_env_density_webhook()
        if env_den and env_den not in discord_urls:
            discord_urls.append(env_den)

    for wurl in discord_urls:
        asyncio.create_task(send_density_discord(wurl, event))
    if target_ids:
        asyncio.create_task(_broadcast_messages(target_ids, text, _build_main_keyboard()))

    await db_execute(
        "INSERT INTO densities (utc_date, utc_time, exchange, market, symbol, side, wall_price, current_price, "
        "dist_pct, wall_usd, ratio, age_sec, volume_24h_usd) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            today_utc,
            event.timestamp_utc,
            event.exchange,
            event.market,
            event.symbol,
            event.side.value,
            event.wall_price,
            event.current_price,
            event.dist_pct,
            event.wall_usd,
            event.ratio,
            event.age_sec,
            event.volume_24h_usd,
        ),
    )
    _api_cache["ts"] = 0.0
    _notify_sse("DENSITY")


async def handle_zaval_event(event: ZavalEvent) -> None:
    if is_zaval_symbol_blocked(event.symbol, event.exchange):
        return
    is_bid = event.side == DensitySide.BID
    emoji = "🟢" if is_bid else "🔴"
    side_ru = "BID · Завал снизу (отскок в LONG)" if is_bid else "ASK · Завал сверху (отскок в SHORT)"
    age_txt = format_duration_ru(event.age_sec)
    text = (
        f"🏔 <b>ЗАВАЛ СТАКАНА | {event.exchange} {event.market}</b>\n"
        f"Монета: <code>{event.symbol}</code> — {emoji} <b>{side_ru}</b>\n"
        f"Сумма завала: <b>${event.total_usd:,.0f}</b> ({event.levels_count} плотн. в зоне <b>{event.min_dist_pct:g}%–{event.max_dist_pct:g}%</b>)\n"
        f"Перекос сторон: <b>×{event.imbalance:g}</b> (против ${event.opp_total_usd:,.0f}) · <b>{event.vol_share_pct:g}%</b> от 24ч\n"
        f"Держится: <b>{age_txt}</b> | Тек. цена: <code>{event.current_price:g}</code> | 24ч: <b>${event.volume_24h_usd:,.0f}</b>"
    )

    users = await get_cached_users()
    base = extract_base_asset(event.symbol)
    target_ids: List[int] = []
    discord_urls: List[str] = []
    for u in users:
        uid = int(u["user_id"])
        if uid <= 0:
            continue
        if int(u.get("enable_zaval") if u.get("enable_zaval") is not None else 1) == 0:
            continue
        banned_map = parse_banned_coins(u.get("banned_coins"))
        if is_coin_banned(base, banned_map, "DENSITY"):
            continue
        zcfg_u = normalize_zaval_config(u.get("zaval_config"))
        if zaval_matches_user_config(
            event.side.value,
            event.total_usd,
            event.imbalance,
            event.vol_share_pct,
            event.levels_count,
            event.age_sec,
            zcfg_u,
            exchange=event.exchange,
        ):
            target_ids.append(uid)
            disc_cfg = normalize_discord_config(u.get("discord_config"))
            wurl = resolve_webhook_url(disc_cfg, "ZAVAL")
            if wurl and wurl not in discord_urls:
                discord_urls.append(wurl)

    if zaval_engine.enabled and zaval_matches_user_config(
        event.side.value,
        event.total_usd,
        event.imbalance,
        event.vol_share_pct,
        event.levels_count,
        event.age_sec,
        zaval_engine.config,
        exchange=event.exchange,
    ):
        env_zav = get_env_zaval_webhook()
        if env_zav and env_zav not in discord_urls:
            discord_urls.append(env_zav)

    for wurl in discord_urls:
        asyncio.create_task(send_zaval_discord(wurl, event))
    if target_ids:
        asyncio.create_task(_broadcast_messages(target_ids, text, _build_main_keyboard()))
    _notify_sse("ZAVAL")


engine = UptickEngine(on_uptick=handle_uptick_event)
robot_engine = RobotEngine(on_robot=handle_robot_event)
zaval_engine = ZavalEngine(on_zaval=handle_zaval_event)
density_engine = DensityEngine(on_density=handle_density_event, zaval_engine=zaval_engine)


async def load_engine_zaval_config() -> None:
    """Загружает сохранённую конфигурацию Завала стакана из БД при старте."""
    try:
        rows = await db_fetchall(
            "SELECT user_id, enable_zaval, zaval_config FROM users "
            "WHERE zaval_config IS NOT NULL AND zaval_config != '{}'"
        )
        if rows:
            row = rows[-1]
            en = int(row.get("enable_zaval") if row.get("enable_zaval") is not None else 1) == 1
            zaval_engine.update_config(normalize_zaval_config(row.get("zaval_config")), enabled=en)
    except Exception as exc:
        logger.debug("Не удалось загрузить zaval_config из БД: %s", exc)


async def persist_exchange_density_settings() -> None:
    """Сохраняет иерархические настройки бирж в exchange_settings.json и таблицу exchange_density_settings."""
    try:
        density_engine.settings_store.save_to_file()
    except Exception as exc:
        logger.debug("Ошибка записи exchange_settings.json: %s", exc)
    try:
        rows = density_engine.settings_store.export_rows()
        await db_execute("DELETE FROM exchange_density_settings")
        for ex_id, mk_type, pair, ftype, pval in rows:
            await db_execute(
                "INSERT INTO exchange_density_settings (exchange_id, market_type, trading_pair, filter_type, parameter_value) "
                "VALUES (?, ?, ?, ?, ?)",
                (ex_id, mk_type, pair, ftype, pval),
            )
    except Exception as exc:
        logger.debug("Ошибка сохранения exchange_density_settings в БД: %s", exc)


async def load_engine_density_config() -> None:
    """Загружает сохранённую конфигурацию скринера плотностей и индивидуальные настройки бирж из БД."""
    try:
        rows = await db_fetchall(
            "SELECT user_id, density_config FROM users "
            "WHERE density_config IS NOT NULL AND density_config != '{}'"
        )
        if rows:
            dcfg = normalize_density_config(rows[-1].get("density_config"))
            density_engine.update_config(dcfg)
    except Exception as exc:
        logger.debug("Не удалось загрузить density_config из БД: %s", exc)
    try:
        ex_rows = await db_fetchall(
            "SELECT exchange_id, market_type, trading_pair, filter_type, parameter_value FROM exchange_density_settings"
        )
        if ex_rows:
            density_engine.settings_store.import_rows(ex_rows)
            logger.info("Загружены индивидуальные настройки бирж из БД (%s параметров).", len(ex_rows))
    except Exception as exc:
        logger.debug("Не удалось загрузить exchange_density_settings из БД: %s", exc)


register_exchange_menu(dp, density_engine.settings_store, persist_exchange_density_settings)


async def load_engine_robot_config() -> None:
    """Загружает сохранённую конфигурацию Покупаша/Продаваша и Аптиков из БД при старте."""
    try:
        rows = await db_fetchall(
            "SELECT user_id, min_robot_usd, robot_config FROM users "
            "WHERE robot_config IS NOT NULL AND robot_config != '{}'"
        )
        if rows:
            row = rows[-1]
            rcfg = normalize_robot_config(row.get("robot_config"), fallback_min_total=row.get("min_robot_usd"))
            robot_engine.update_config(rcfg)
    except Exception as exc:
        logger.debug("Не удалось загрузить robot_config из БД: %s", exc)
    try:
        urows = await db_fetchall(
            "SELECT user_id, min_volume, uptick_config FROM users "
            "WHERE uptick_config IS NOT NULL AND uptick_config != '{}'"
        )
        if urows:
            urow = urows[-1]
            ucfg = normalize_uptick_config(urow.get("uptick_config"), fallback_min_vol=urow.get("min_volume"))
            engine.update_config(ucfg)
    except Exception as exc:
        logger.debug("Не удалось загрузить uptick_config из БД: %s", exc)


BOT_LATEST_CHANGELOG: List[str] = [
    "Плотности: добавлена команда /exchanges — полностью независимые настройки для каждой биржи, рынка (Spot/Futures), пары и Global Settings + Density Score (0–100) + фильтры",
    "Аптики: ускоренный WS-детект (подтверждение 2+ тиками за 120мс без REST-лага), динамический коридор KuCoin, спред % и счётчик касаний за сегодня",
    "Покупаш/Продаваш: убран Bitget Futures (остался Bitget Spot), жёсткий фильтр от акций/металлов/нефти/стейблов/тяжей",
    "Покупаш/Продаваш: обязательный минимум $60K/60с + ускорение к прошлым 5м/10м + подтверждённый ценовой импакт",
    "Плотности: добавлены анти-ММ фильтры (зеркало и сетка), анти-фантом (5 сканов подряд без миганий) и фильтр мёртвых монет",
    "Добавлен Binance Alpha в Покупаш/Продаваш, Плотности и Завалы",
    "Завал стакана вынесен в отдельный модуль zaval.py, отдельную вкладку в Mini App и отдельный Discord-канал",
    "Все алерты переведены на русский, карточки Покупаш/Продаваш в Discord сделаны компактными и читаемыми",
]


async def notify_bot_updated() -> None:
    """Отправляет уведомление в Telegram и Discord после успешного деплоя / запуска бота."""
    await asyncio.sleep(4)
    try:
        users = await db_fetchall("SELECT user_id, discord_config FROM users")
        target_ids = [int(u["user_id"]) for u in users if int(u.get("user_id") or 0) > 0]
        commit_sha = (os.getenv("RENDER_GIT_COMMIT") or "").strip()[:7]
        commit_line = f"\nВерсия: <code>{commit_sha}</code>" if commit_sha else ""
        now_utc = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        rcfg = robot_engine.config

        discord_urls: List[str] = []
        for u in users:
            dcfg = normalize_discord_config(u.get("discord_config"))
            for kind in ("UPTICK", "ROBOT", "DENSITY", "ZAVAL"):
                wurl = resolve_webhook_url(dcfg, kind)
                if wurl and wurl not in discord_urls:
                    discord_urls.append(wurl)
        if not users:
            for kind in ("UPTICK", "ROBOT", "DENSITY", "ZAVAL"):
                u_env = resolve_webhook_url({}, kind)
                if u_env and u_env not in discord_urls:
                    discord_urls.append(u_env)

        if discord_urls:
            asyncio.create_task(
                send_startup_discord(
                    discord_urls,
                    commit_sha,
                    now_utc,
                    rcfg,
                    session=_http_session,
                    changelog=BOT_LATEST_CHANGELOG,
                    density_cfg=density_engine.config,
                    zaval_cfg=zaval_engine.config,
                )
            )

        if not target_ids:
            return
        zav_ex_cnt = len(zaval_engine.config.get("exchanges", [])) or 4
        text = (
            "🚀 <b>Бот обновлён и запущен!</b>"
            f"{commit_line}\n"
            f"Время запуска: <code>{now_utc}</code>\n\n"
            "<b>📡 Активные функции:</b>\n"
            "• ⚡ <b>Аптики</b> (WebSocket · 7 бирж): активны\n"
            f"• 🤖 <b>Покупаш/Продаваш</b> (11 WS · {len(rcfg['exchanges'])} бирж): "
            f"от <b>${max(60000.0, float(rcfg['min_total_usd'])):,.0f}</b> / 60с + ускор. 5м/10м + импакт\n"
            f"• 🧱 <b>Плотности</b> (8 бирж · Фьюч+Спот + BinanceAlpha): анти-ММ + анти-фантом, выдержка {density_engine.config['min_age_sec']:g}с, дист. ≤{density_engine.config['max_dist_pct']:g}%\n"
            f"• 🏔 <b>Завал стакана</b> (отдельный модуль · {zav_ex_cnt} бирж + вкладка в Mini App): {'вкл' if zaval_engine.enabled else 'выкл'}\n\n"
            "Скринер работает 24/7."
        )
        await _broadcast_messages(target_ids, text, _build_main_keyboard())
        logger.info("Уведомление об обновлении отправлено (%s польз.)", len(target_ids))
    except Exception as exc:
        logger.warning("Не удалось отправить уведомление об обновлении: %s", exc)


@dp.message(Command("start"))
async def cmd_start(message: types.Message) -> None:
    if not message.from_user:
        return
    await db_execute(
        "INSERT INTO users (user_id) VALUES (?) ON CONFLICT(user_id) DO NOTHING",
        (message.from_user.id,),
    )
    invalidate_users_cache()
    text = (
        "👋 <b>Мультибиржевой скринер Аптиков и Роботов (WebSocket)</b>\n\n"
        "• ⚡ <b>Аптики</b> (Binance, Bybit, OKX, Bitget, Gate, KuCoin, Aster) — проверка реальной плотности у планки (включая акции и металлы)\n"
        "• 🤖 <b>Покупаш / Продаваш</b> (Binance, Bybit, OKX, Bitget, Gate, Aster) — полная настройка под себя\n"
        "• 🧱 <b>Плотности в стакане</b> (Binance, Bybit, OKX, Bitget) — крупные стенки с защитой от спуфинга\n\n"
        "<b>Команды:</b>\n"
        "/status — активные сигналы сейчас\n"
        "/exchanges — индивидуальные настройки каждой биржи (Плотности)\n"
        "/robotcfg — настройки Покупаша / Продаваша\n"
        "/densitycfg — настройки Плотностей\n"
        "/upticks on|off — вкл/выкл Аптики\n"
        "/robots on|off — вкл/выкл Покупаш / Продаваш\n"
        "/densities on|off — вкл/выкл Плотности\n"
        "/minvol 500000 — мин. оборот 24ч для Аптиков ($)\n"
        "/robotmin 25000 — мин. объём Покупаша / Продаваша ($)\n"
        "/densitymin 150000 — мин. размер плотности ($)\n"
        "/ban COIN [uptick|robot|all] — скрыть монету\n"
        "/unban COIN — вернуть монету"
    )
    await message.answer(text, parse_mode="HTML", reply_markup=_build_main_keyboard())


@dp.message(Command("status"))
async def cmd_status(message: types.Message) -> None:
    upticks = engine.get_active_upticks()
    robots = robot_engine.get_active_robots()
    lines: List[str] = []
    if upticks:
        lines.append("⚡ <b>Активные аптики сейчас:</b>")
        for ex, sym, side, _, wall in upticks[:10]:
            em = "🟢" if side == UptickSide.LONG else "🔴"
            lines.append(f"• {ex} | <code>{sym}</code> — {em} <b>{side.value}</b> (🧱 ${wall:,.0f})")
    else:
        lines.append("⚡ Активных аптиков прямо сейчас нет.")
    lines.append("")
    if robots:
        lines.append("🤖 <b>Покупаш / Продаваш сейчас:</b>")
        for ex, sym, side, usd, cnt, avg_int, avg_pr, _, _ in robots[:10]:
            lbl = "🟢 ПОКУПАШ" if side == RobotSide.BUY else "🔴 ПРОДАВАШ"
            lines.append(f"• {ex} | <code>{sym}</code> — <b>{lbl}</b> (${usd:,.0f}, {cnt}× ~${avg_pr:,.0f} / {avg_int:.1f}с)")
    else:
        lines.append("🤖 Активных Покупашей / Продавашей сейчас нет.")
    lines.append("")
    densities = density_engine.get_active_densities()
    if densities:
        lines.append("🧱 <b>Крупные плотности сейчас:</b>")
        for ex, mk, sym, side, w_px, _, d_pct, w_usd, rat, age_s, _ in densities[:8]:
            em = "🟢" if side == DensitySide.BID else "🔴"
            lines.append(f"• {ex} {mk} | <code>{sym}</code> — {em} <b>{side.value}</b> ${w_usd:,.0f} @ <code>{w_px:g}</code> ({d_pct:g}%, {format_duration_ru(age_s)})")
    else:
        lines.append("🧱 Активных крупных плотностей сейчас нет.")
    await message.answer("\n".join(lines), parse_mode="HTML", reply_markup=_build_main_keyboard())


@dp.message(Command("minvol"))
async def cmd_minvol(message: types.Message) -> None:
    if not message.from_user:
        return
    try:
        parts = (message.text or "").split()
        val = max(0.0, float(parts[1]))
        await db_execute(
            "INSERT INTO users (user_id, min_volume) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET min_volume = excluded.min_volume",
            (message.from_user.id, val),
        )
        invalidate_users_cache()
        await message.answer(f"✅ Мин. оборот 24ч для Аптиков: <b>${val:,.0f}</b>", parse_mode="HTML")
    except Exception:
        await message.answer("Использование: <code>/minvol 500000</code>", parse_mode="HTML")


@dp.message(Command("upticks"))
async def cmd_upticks_toggle(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    arg = parts[1].strip().lower() if len(parts) > 1 else ""
    if arg not in ("on", "off", "1", "0"):
        await message.answer("Использование: <code>/upticks on</code> или <code>/upticks off</code>", parse_mode="HTML")
        return
    en = 1 if arg in ("on", "1") else 0
    await db_execute(
        "INSERT INTO users (user_id, enable_upticks) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET enable_upticks = excluded.enable_upticks",
        (message.from_user.id, en),
    )
    invalidate_users_cache()
    await message.answer(f"⚡ Аптики: <b>{'ВКЛЮЧЕНЫ' if en else 'ВЫКЛЮЧЕНЫ'}</b>", parse_mode="HTML")


@dp.message(Command("robots"))
async def cmd_robots_toggle(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    arg = parts[1].strip().lower() if len(parts) > 1 else ""
    if arg not in ("on", "off", "1", "0"):
        await message.answer("Использование: <code>/robots on</code> или <code>/robots off</code>", parse_mode="HTML")
        return
    en = 1 if arg in ("on", "1") else 0
    await db_execute(
        "INSERT INTO users (user_id, enable_robots) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET enable_robots = excluded.enable_robots",
        (message.from_user.id, en),
    )
    invalidate_users_cache()
    await message.answer(f"🤖 Покупаш / Продаваш: <b>{'ВКЛЮЧЕНЫ' if en else 'ВЫКЛЮЧЕНЫ'}</b>", parse_mode="HTML")


@dp.message(Command("ban"))
async def cmd_ban(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    if len(parts) < 2:
        await message.answer("Использование: <code>/ban WIF</code> или <code>/ban WIF robot</code>", parse_mode="HTML")
        return
    base = extract_base_asset(parts[1])
    if not base:
        await message.answer("Некорректный тикер монеты.")
        return
    scope_raw = parts[2].strip().upper() if len(parts) > 2 else "ALL"
    scope = scope_raw if scope_raw in ("ALL", "UPTICK", "ROBOT", "DENSITY") else "ALL"
    row = await db_fetchone("SELECT banned_coins FROM users WHERE user_id = ?", (message.from_user.id,))
    bmap = parse_banned_coins(row.get("banned_coins") if row else None)
    bmap[base] = scope
    await db_execute(
        "INSERT INTO users (user_id, banned_coins) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET banned_coins = excluded.banned_coins",
        (message.from_user.id, json.dumps(bmap)),
    )
    invalidate_users_cache()
    await message.answer(f"🚫 Монета <b>{base}</b> скрыта ({scope}).", parse_mode="HTML")


@dp.message(Command("unban"))
async def cmd_unban(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    if len(parts) < 2:
        await message.answer("Использование: <code>/unban WIF</code>", parse_mode="HTML")
        return
    base = extract_base_asset(parts[1])
    row = await db_fetchone("SELECT banned_coins FROM users WHERE user_id = ?", (message.from_user.id,))
    bmap = parse_banned_coins(row.get("banned_coins") if row else None)
    bmap.pop(base, None)
    await db_execute(
        "INSERT INTO users (user_id, banned_coins) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET banned_coins = excluded.banned_coins",
        (message.from_user.id, json.dumps(bmap)),
    )
    invalidate_users_cache()
    await message.answer(f"✅ Монета <b>{base}</b> снова активна.", parse_mode="HTML")


@dp.message(Command("robotmin"))
async def cmd_robotmin(message: types.Message) -> None:
    if not message.from_user:
        return
    try:
        parts = (message.text or "").split()
        val = max(2000.0, float(parts[1]))
        row = await db_fetchone("SELECT robot_config FROM users WHERE user_id = ?", (message.from_user.id,))
        rcfg = normalize_robot_config(row.get("robot_config") if row else None, fallback_min_total=val)
        rcfg["min_total_usd"] = round(val, 2)
        await db_execute(
            "INSERT INTO users (user_id, min_robot_usd, robot_config) VALUES (?, ?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET min_robot_usd = excluded.min_robot_usd, robot_config = excluded.robot_config",
            (message.from_user.id, val, json.dumps(rcfg)),
        )
        invalidate_users_cache()
        robot_engine.update_config(rcfg)
        await message.answer(f"✅ Мин. объём Покупаша / Продаваша: <b>${val:,.0f}</b>", parse_mode="HTML")
    except Exception:
        await message.answer("Использование: <code>/robotmin 25000</code>", parse_mode="HTML")


@dp.message(Command("zaval"))
async def cmd_zaval_toggle(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    arg = parts[1].strip().lower() if len(parts) > 1 else ""
    if arg not in ("on", "off", "1", "0"):
        await message.answer("Использование: <code>/zaval on</code> или <code>/zaval off</code>", parse_mode="HTML")
        return
    en = 1 if arg in ("on", "1") else 0
    await db_execute(
        "INSERT INTO users (user_id, enable_zaval) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET enable_zaval = excluded.enable_zaval",
        (message.from_user.id, en),
    )
    zaval_engine.enabled = bool(en)
    invalidate_users_cache()
    await message.answer(f"🏔 Завал стакана: <b>{'ВКЛЮЧЁН' if en else 'ВЫКЛЮЧЕН'}</b>", parse_mode="HTML")


@dp.message(Command("zavalcfg"))
async def cmd_zavalcfg(message: types.Message) -> None:
    if not message.from_user:
        return
    row = await db_fetchone("SELECT enable_zaval, zaval_config FROM users WHERE user_id = ?", (message.from_user.id,))
    zcfg = normalize_zaval_config(row.get("zaval_config") if row else None)
    en = int(row.get("enable_zaval") if row and row.get("enable_zaval") is not None else 1) == 1
    text = (
        f"🏔 <b>Настройки Завала стакана ({'ВКЛ' if en else 'ВЫКЛ'}):</b>\n\n"
        f"• Мин. сумма завала: <b>${zcfg['min_total_usd']:,.0f}</b>\n"
        f"• Зона от цены: <b>до {zcfg['max_dist_pct']:g}%</b>\n"
        f"• Перекос BID/ASK: <b>от ×{zcfg['min_imbalance']:g}</b>\n"
        f"• Мин. доля от 24ч оборота: <b>{zcfg['min_vol_share_pct']:g}%</b>\n"
        f"• Мин. кол-во плотностей: <b>{zcfg['min_levels']} шт</b>\n"
        f"• Выдержка без снятия: <b>{zcfg['min_age_sec']:g} сек</b>\n"
        f"• 1 алерт по монете раз в: <b>{zcfg['repeat_hours']:g} ч</b>\n\n"
        "Вкл/выкл: <code>/zaval on</code> | <code>/zaval off</code>"
    )
    await message.answer(text, parse_mode="HTML", reply_markup=_build_main_keyboard())


@dp.message(Command("densities"))
async def cmd_densities_toggle(message: types.Message) -> None:
    if not message.from_user:
        return
    parts = (message.text or "").split()
    arg = parts[1].strip().lower() if len(parts) > 1 else ""
    if arg not in ("on", "off", "1", "0"):
        await message.answer("Использование: <code>/densities on</code> или <code>/densities off</code>", parse_mode="HTML")
        return
    en = 1 if arg in ("on", "1") else 0
    await db_execute(
        "INSERT INTO users (user_id, enable_densities) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET enable_densities = excluded.enable_densities",
        (message.from_user.id, en),
    )
    invalidate_users_cache()
    await message.answer(f"🧱 Плотности: <b>{'ВКЛЮЧЕНЫ' if en else 'ВЫКЛЮЧЕНЫ'}</b>", parse_mode="HTML")


@dp.message(Command("densitymin"))
async def cmd_densitymin(message: types.Message) -> None:
    if not message.from_user:
        return
    try:
        parts = (message.text or "").split()
        val = max(10_000.0, float(parts[1]))
        row = await db_fetchone("SELECT density_config FROM users WHERE user_id = ?", (message.from_user.id,))
        dcfg = normalize_density_config(row.get("density_config") if row else None)
        dcfg["min_wall_usd"] = round(val, 2)
        await db_execute(
            "INSERT INTO users (user_id, density_config) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET density_config = excluded.density_config",
            (message.from_user.id, json.dumps(dcfg)),
        )
        invalidate_users_cache()
        density_engine.update_config(dcfg)
        await message.answer(f"✅ Мин. размер плотности: <b>${val:,.0f}</b>", parse_mode="HTML")
    except Exception:
        await message.answer("Использование: <code>/densitymin 150000</code>", parse_mode="HTML")


@dp.message(Command("densitycfg"))
async def cmd_densitycfg(message: types.Message) -> None:
    if not message.from_user:
        return
    row = await db_fetchone("SELECT density_config FROM users WHERE user_id = ?", (message.from_user.id,))
    dcfg = normalize_density_config(row.get("density_config") if row else None)
    side_txt = {"BOTH": "BID + ASK", "BID": "Только BID (Поддержка)", "ASK": "Только ASK (Сопротивление)"}[dcfg["side_mode"]]
    text = (
        "🧱 <b>Настройки скринера плотностей:</b>\n\n"
        f"• Сторона: <b>{side_txt}</b>\n"
        f"• Мин. размер стенки: <b>${dcfg['min_wall_usd']:,.0f}</b>\n"
        f"• Макс. дистанция от цены: <b>{dcfg['max_dist_pct']:g}%</b>\n"
        f"• Мин. время жизни: <b>{dcfg['min_age_sec']:g} сек</b>\n"
        f"• Мин. аномалия к стакану: <b>×{dcfg['min_ratio']:g}</b>\n"
        f"• Мин. оборот 24ч: <b>${dcfg['min_vol24h']:,.0f}</b>\n"
        f"• Пауза повтора: <b>{dcfg['cooldown_sec']:g} сек</b>\n"
        f"• Биржи: <b>{', '.join(dcfg['exchanges'])}</b>\n\n"
        "Изменить все параметры удобно в Mini App → вкладка <b>⚙️ Настройки</b>."
    )
    await message.answer(text, parse_mode="HTML", reply_markup=_build_main_keyboard())


@dp.message(Command("robotcfg"))
async def cmd_robotcfg(message: types.Message) -> None:
    if not message.from_user:
        return
    row = await db_fetchone("SELECT min_robot_usd, robot_config FROM users WHERE user_id = ?", (message.from_user.id,))
    rcfg = normalize_robot_config(
        row.get("robot_config") if row else None,
        fallback_min_total=row.get("min_robot_usd") if row else None,
    )
    max_p = f"${rcfg['max_print_usd']:,.0f}" if rcfg["max_print_usd"] > 0 else "без лимита"
    side_txt = {"BOTH": "Покупаш + Продаваш", "BUY": "Только Покупаш", "SELL": "Только Продаваш"}[rcfg["side_mode"]]
    text = (
        "⚙️ <b>Настройки Покупаш / Продаваш:</b>\n\n"
        f"• Направление: <b>{side_txt}</b>\n"
        f"• Окно анализа: <b>{rcfg['window_sec']:g} сек</b>\n"
        f"• Размер 1 удара: <b>${rcfg['min_print_usd']:,.0f} — {max_p}</b>\n"
        f"• Общий объём за окно: <b>от ${rcfg['min_total_usd']:,.0f}</b>\n"
        f"• Кол-во ударов: <b>от {rcfg['min_prints']} шт</b>\n"
        f"• Интервал между ударами: <b>{rcfg['min_interval_sec']:g} — {rcfg['max_interval_sec']:g} сек</b>\n"
        f"• Перекос дельты: <b>от {rcfg['min_dominance']:g}%</b>\n"
        f"• Мин. оборот 24ч: <b>${rcfg['min_vol24h']:,.0f}</b>\n"
        f"• Пауза повтора: <b>{rcfg['cooldown_sec']:g} сек</b>\n"
        f"• Строгий ритм/лоты: <b>{'Да' if rcfg['strict_pattern'] else 'Нет'}</b>\n"
        f"• Биржи: <b>{', '.join(rcfg['exchanges'])}</b>\n\n"
        "Изменить все параметры удобно в Mini App → вкладка <b>⚙️ Настройки</b>."
    )
    await message.answer(text, parse_mode="HTML", reply_markup=_build_main_keyboard())


# ==================== MINI APP HTML ====================

WEBAPP_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
    <title>Uptick & Robot Screener</title>
    <script src="https://telegram.org/js/telegram-web-app.js"></script>
    <style>
        :root {
            --bg: #0c0f16;
            --card: #151a24;
            --card-2: #1b2230;
            --text: #eef2f8;
            --hint: #8b95a7;
            --border: rgba(255,255,255,0.08);
            --long: #16c784;
            --short: #ea3943;
            --gold: #f5b942;
            --accent: #3b82f6;
        }
        * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
        body {
            margin: 0; padding: 12px 12px 84px;
            background: var(--bg); color: var(--text);
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            font-size: 14px;
        }
        .topbar {
            display: flex; align-items: center; justify-content: space-between;
            gap: 8px; margin-bottom: 10px;
        }
        .brand { font-size: 16px; font-weight: 800; letter-spacing: 0.2px; display: flex; align-items: center; gap: 6px; }
        .top-actions { display: flex; gap: 6px; }
        .chip-btn {
            border: 1px solid var(--border); background: var(--card); color: var(--text);
            padding: 6px 10px; border-radius: 10px; font-size: 12px; font-weight: 700;
            cursor: pointer; display: inline-flex; align-items: center; gap: 4px;
        }
        .chip-btn.active { border-color: rgba(22,199,132,0.55); background: rgba(22,199,132,0.14); color: var(--long); }
        .chip-btn.muted { border-color: rgba(234,57,67,0.55); background: rgba(234,57,67,0.14); color: var(--short); }

        .mode-bar { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-bottom: 10px; }
        .mode-pill {
            display: flex; align-items: center; justify-content: space-between;
            padding: 8px 10px; border-radius: 11px; border: 1px solid var(--border);
            background: var(--card); color: var(--hint); font-size: 12px; font-weight: 700;
            cursor: pointer;
        }
        .mode-pill.on { border-color: rgba(22,199,132,0.45); color: var(--text); }
        .mode-pill .st { font-size: 10px; padding: 2px 6px; border-radius: 6px; background: rgba(255,255,255,0.06); }
        .mode-pill.on .st { background: rgba(22,199,132,0.2); color: var(--long); }

        .tabs {
            display: grid; grid-template-columns: repeat(3, 1fr); gap: 6px;
            background: var(--card); padding: 4px; border-radius: 12px;
            border: 1px solid var(--border); margin-bottom: 12px;
        }
        .tab-btn {
            border: none; background: transparent; color: var(--hint);
            padding: 8px 6px; border-radius: 9px; font-size: 12px; font-weight: 700; cursor: pointer;
        }
        .tab-btn.active { background: var(--accent); color: #fff; }
        .panel { display: none; }
        .panel.active { display: block; }

        .section-title {
            display: flex; justify-content: space-between; align-items: center;
            font-size: 12px; font-weight: 700; color: var(--hint);
            text-transform: uppercase; letter-spacing: 0.4px; margin: 12px 2px 8px;
        }
        .live-box {
            display: flex; flex-direction: column; gap: 6px;
            background: var(--card); border: 1px solid var(--border);
            border-radius: 12px; padding: 10px; min-height: 44px;
        }
        .empty { color: var(--hint); font-size: 12px; text-align: center; padding: 10px 4px; }

        .filter-row { display: flex; gap: 6px; overflow-x: auto; padding-bottom: 6px; margin-bottom: 6px; }
        .f-pill {
            border: 1px solid var(--border); background: var(--card); color: var(--hint);
            padding: 5px 10px; border-radius: 999px; font-size: 11px; font-weight: 700;
            cursor: pointer; white-space: nowrap;
        }
        .f-pill.active { background: var(--text); color: var(--bg); border-color: var(--text); }

        .card {
            background: var(--card); border: 1px solid var(--border);
            border-radius: 12px; padding: 10px 12px; margin-bottom: 8px;
            border-left: 3px solid var(--accent); cursor: pointer;
        }
        .card.long { border-left-color: var(--long); }
        .card.short { border-left-color: var(--short); }
        .card-top { display: flex; justify-content: space-between; align-items: center; gap: 6px; margin-bottom: 5px; }
        .sym-wrap { display: flex; align-items: center; gap: 6px; font-weight: 800; font-size: 14px; }
        .ex-tag {
            font-size: 10px; font-weight: 700; padding: 2px 6px; border-radius: 6px;
            background: rgba(255,255,255,0.08); color: var(--text);
        }
        .side-badge {
            font-size: 11px; font-weight: 800; padding: 2px 7px; border-radius: 6px;
        }
        .side-badge.long { background: rgba(22,199,132,0.18); color: var(--long); }
        .side-badge.short { background: rgba(234,57,67,0.18); color: var(--short); }
        .wall-badge {
            font-size: 11px; font-weight: 800; padding: 2px 7px; border-radius: 6px;
            background: rgba(245,185,66,0.18); color: var(--gold);
        }
        .ban-x {
            border: none; background: rgba(234,57,67,0.16); color: var(--short);
            width: 22px; height: 22px; border-radius: 6px; font-weight: 800;
            font-size: 12px; cursor: pointer; display: inline-flex; align-items: center; justify-content: center;
        }
        .card-meta { display: flex; justify-content: space-between; flex-wrap: wrap; gap: 6px; font-size: 12px; color: var(--hint); }
        .card-meta b { color: var(--text); }

        .setting-box {
            background: var(--card); border: 1px solid var(--border);
            border-radius: 12px; padding: 12px; margin-bottom: 10px;
        }
        .setting-label { display: block; font-size: 13px; font-weight: 800; margin-bottom: 8px; }
        .meta { font-size: 12px; color: var(--hint); }
        .toggle-row {
            display: flex; align-items: center; justify-content: space-between;
            padding: 6px 0; font-size: 13px;
        }
        .toggle-row input[type="checkbox"] { width: 18px; height: 18px; accent-color: var(--long); }
        input[type="number"], input[type="text"], select {
            background: var(--card-2); color: var(--text); border: 1px solid var(--border);
            border-radius: 9px; padding: 8px 10px; font-size: 13px; outline: none;
        }
        .input-row { display: flex; gap: 8px; }
        .input-row input { flex: 1; }
        .btn {
            border: none; background: var(--accent); color: #fff;
            padding: 9px 14px; border-radius: 9px; font-size: 13px; font-weight: 700; cursor: pointer;
        }
        .btn.sec { background: var(--card-2); color: var(--text); border: 1px solid var(--border); }
        .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-bottom: 8px; }
        .field-group { display: flex; flex-direction: column; gap: 4px; }
        .field-group input, .field-group select { width: 100%; }
        .field-lbl { font-size: 11px; color: var(--hint); font-weight: 600; }
        .preset-row { display: grid; grid-template-columns: repeat(3, 1fr); gap: 6px; margin-bottom: 10px; }
        .preset-btn {
            padding: 8px 6px; border-radius: 9px; border: 1px solid var(--border);
            background: rgba(255,255,255,0.04); color: var(--text); font-size: 11px;
            font-weight: 700; cursor: pointer;
        }
        .preset-btn:active { background: var(--accent); border-color: var(--accent); color: #fff; }
        .cfg-summary {
            display: flex; align-items: center; justify-content: space-between; gap: 8px;
            padding: 8px 10px; border-radius: 10px; background: var(--card);
            border: 1px solid var(--border); font-size: 11px; color: var(--hint); margin-bottom: 10px;
        }
        .cfg-summary b { color: var(--text); }
        .cfg-edit-btn {
            border: 1px solid var(--border); background: rgba(255,255,255,0.06); color: var(--text);
            border-radius: 8px; padding: 4px 8px; font-size: 11px; font-weight: 700; cursor: pointer; white-space: nowrap;
        }
        .ex-checks { display: flex; flex-wrap: wrap; gap: 6px; margin: 6px 0 10px; }
        .ex-chk {
            display: inline-flex; align-items: center; gap: 5px; padding: 6px 9px;
            border-radius: 9px; border: 1px solid var(--border); background: rgba(255,255,255,0.03);
            color: var(--hint); font-size: 12px; font-weight: 700; cursor: pointer;
        }
        .ex-chk.on { border-color: rgba(22,199,132,0.55); background: rgba(22,199,132,0.14); color: var(--text); }
        .ban-tags { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
        .ban-tag {
            display: inline-flex; align-items: center; gap: 6px; padding: 5px 9px;
            border-radius: 8px; background: rgba(234,57,67,0.14); border: 1px solid rgba(234,57,67,0.35);
            font-size: 12px; font-weight: 700;
        }
        .ban-tag button { border: none; background: transparent; color: var(--short); font-weight: 800; cursor: pointer; }

        .modal-bg {
            position: fixed; inset: 0; background: rgba(0,0,0,0.68);
            display: none; align-items: center; justify-content: center; padding: 16px; z-index: 100;
        }
        .modal-bg.open { display: flex; }
        .modal {
            width: 100%; max-width: 340px; background: var(--card); border: 1px solid var(--border);
            border-radius: 14px; padding: 16px; display: flex; flex-direction: column; gap: 8px;
        }
        .toast {
            position: fixed; bottom: 18px; left: 50%; transform: translateX(-50%);
            background: #1f2937; color: #fff; padding: 9px 14px; border-radius: 10px;
            font-size: 12px; font-weight: 700; opacity: 0; pointer-events: none;
            transition: opacity 0.2s; z-index: 200; border: 1px solid var(--border);
        }
        .toast.show { opacity: 1; }
    </style>
</head>
<body>
    <div class="topbar">
        <div class="brand">⚡ Screener <span style="font-size:11px;color:var(--long)">WS</span></div>
        <div class="top-actions">
            <button id="mute-btn" class="chip-btn active" onclick="toggleMute()">🔊 Звук</button>
            <button id="tiger-btn" class="chip-btn" onclick="connectTiger(true)">🐯 Tiger</button>
        </div>
    </div>

    <div class="mode-bar">
        <button id="pill-upticks" class="mode-pill on" onclick="quickToggleFeature('upticks')">
            <span>⚡ Аптики</span><span class="st" id="pill-up-st">ON</span>
        </button>
        <button id="pill-robots" class="mode-pill on" onclick="quickToggleFeature('robots')">
            <span>🤖 Роботы</span><span class="st" id="pill-rob-st">ON</span>
        </button>
        <button id="pill-densities" class="mode-pill on" onclick="quickToggleFeature('densities')">
            <span>🧱 Плотн.</span><span class="st" id="pill-den-st">ON</span>
        </button>
        <button id="pill-zaval" class="mode-pill on" onclick="quickToggleFeature('zaval')">
            <span>🏔 Завал</span><span class="st" id="pill-zav-st">ON</span>
        </button>
    </div>

    <div class="tabs">
        <button class="tab-btn active" id="btn-tab-upticks" onclick="switchTab('upticks')">⚡ Аптики</button>
        <button class="tab-btn" id="btn-tab-robots" onclick="switchTab('robots')">🤖 Роботы</button>
        <button class="tab-btn" id="btn-tab-densities" onclick="switchTab('densities')">🧱 Плотн.</button>
        <button class="tab-btn" id="btn-tab-zaval" onclick="switchTab('zaval')">🏔 Завал</button>
        <button class="tab-btn" id="btn-tab-settings" onclick="switchTab('settings')">⚙️</button>
    </div>

    <!-- ВКЛАДКА АПТИКИ -->
    <div id="tab-upticks" class="panel active">
        <div class="section-title">
            <span>🔴 Активные аптики сейчас (WS · 4 биржи)</span>
            <span id="live-up-cnt">0</span>
        </div>
        <div class="live-box" id="live-active-upticks"></div>

        <div class="section-title"><span>📜 История аптиков за сегодня (UTC)</span></div>
        <div class="filter-row" id="uptick-ex-filters"></div>
        <div id="upticks-list"></div>
    </div>

    <!-- ВКЛАДКА ПОКУПАШ / ПРОДАВАШ -->
    <div id="tab-robots" class="panel">
        <div class="cfg-summary">
            <span id="robot-cfg-summary">Окно 25с · Удар $1K+ · 0.35–6с · ≥6 шт · ≥$25K</span>
            <button class="cfg-edit-btn" onclick="switchTab('settings')">⚙️ Настроить</button>
        </div>
        <div class="section-title">
            <span>🤖 Активные роботы сейчас (WS · 6 бирж)</span>
            <span id="live-rob-cnt">0</span>
        </div>
        <div class="live-box" id="live-active-robots"></div>

        <div class="section-title"><span>📜 История Покупаш / Продаваш (UTC)</span></div>
        <div class="filter-row" id="robot-ex-filters"></div>
        <div id="robots-list"></div>
    </div>

    <!-- ВКЛАДКА ПЛОТНОСТИ -->
    <div id="tab-densities" class="panel">
        <div class="cfg-summary">
            <span id="density-cfg-summary">Стенка ≥$150K · Дист ≤1% · Жизнь ≥10с · ×5</span>
            <button class="cfg-edit-btn" onclick="switchTab('settings')">⚙️ Настроить</button>
        </div>
        <div class="section-title">
            <span>🧱 Крупные плотности сейчас (4 биржи)</span>
            <span id="live-den-cnt">0</span>
        </div>
        <div class="live-box" id="live-active-densities"></div>

        <div class="section-title"><span>📜 История плотностей за сегодня (UTC)</span></div>
        <div class="filter-row" id="density-ex-filters"></div>
        <div id="densities-list"></div>
    </div>

    <!-- ВКЛАДКА ЗАВАЛ СТАКАНА -->
    <div id="tab-zaval" class="panel">
        <div class="cfg-summary">
            <span id="zaval-cfg-summary">Сумма ≥$500K · Дист ≤10% · ×4 · Выдержка 5м</span>
            <button class="cfg-edit-btn" onclick="switchTab('settings')">⚙️ Настроить</button>
        </div>
        <div class="section-title">
            <span>🏔 Активные завалы сейчас</span>
            <span id="live-zav-cnt">0</span>
        </div>
        <div class="live-box" id="live-active-zaval"></div>

        <div class="section-title"><span>📜 История завалов (UTC)</span></div>
        <div class="filter-row" id="zaval-ex-filters"></div>
        <div id="zaval-list"></div>
    </div>

    <!-- ВКЛАДКА НАСТРОЙКИ -->
    <div id="tab-settings" class="panel">
        <div class="setting-box">
            <label class="setting-label">🎛 Включение функций (Telegram + Mini App)</label>
            <div class="toggle-row">
                <span>⚡ Аптики (Binance, Bybit, OKX, Bitget, Aster)</span>
                <input type="checkbox" id="set-en-upticks" checked onchange="saveGlobalSettings()">
            </div>
            <div class="toggle-row">
                <span>🤖 Покупаш / Продаваш (6 бирж)</span>
                <input type="checkbox" id="set-en-robots" checked onchange="saveGlobalSettings()">
            </div>
            <div class="toggle-row">
                <span>🧱 Плотности в стакане (7 бирж · Фьюч+Спот)</span>
                <input type="checkbox" id="set-en-densities" checked onchange="saveGlobalSettings()">
            </div>
            <div class="toggle-row">
                <span>🏔 Завал стакана (пачка плотностей, 5 мин)</span>
                <input type="checkbox" id="set-en-zaval" checked onchange="saveGlobalSettings()">
            </div>
        </div>

        <div class="setting-box">
            <label class="setting-label">🏛 Индивидуальные настройки каждой биржи (Плотности)</label>
            <div class="meta" style="margin-bottom:8px;">
                Настройки одной биржи не влияют на другие. Приоритет: Пара → Рынок (Spot/Futures) → Биржа → Global.
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Выберите биржу или Global Settings</span>
                <select id="ex-set-select" onchange="renderSelectedExchangeUI()"></select>
            </div>
            <div id="ex-set-status-row" class="toggle-row">
                <span>Включить биржу</span>
                <input type="checkbox" id="ex-set-enabled" checked>
            </div>
            <div id="ex-set-markets-box">
                <div class="grid-2">
                    <div class="toggle-row" style="padding:2px 0;">
                        <span>Spot ON</span>
                        <input type="checkbox" id="ex-set-spot-en" checked>
                    </div>
                    <div class="toggle-row" style="padding:2px 0;">
                        <span>Futures ON</span>
                        <input type="checkbox" id="ex-set-fut-en" checked>
                    </div>
                </div>
                <div class="grid-2">
                    <div class="field-group">
                        <span class="field-lbl">Spot Мин. плотность ($)</span>
                        <input type="number" id="ex-set-spot-wall" value="300000" min="5000" step="25000">
                    </div>
                    <div class="field-group">
                        <span class="field-lbl">Futures Мин. плотность ($)</span>
                        <input type="number" id="ex-set-fut-wall" value="300000" min="5000" step="25000">
                    </div>
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Confirmation Time (сек)</span>
                    <input type="number" id="ex-set-conf" value="300" min="0" max="3600" step="30">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Макс. дистанция (%)</span>
                    <input type="number" id="ex-set-dist" value="10" min="0.1" max="50" step="0.5">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. Density Score (0–100)</span>
                    <input type="number" id="ex-set-score" value="65" min="0" max="100" step="5">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Режим фильтрации</span>
                    <select id="ex-set-mode" onchange="applySelectedExchangeMode()">
                        <option value="Balanced">Balanced</option>
                        <option value="Strict">Strict</option>
                        <option value="Aggressive">Aggressive</option>
                        <option value="Custom">Custom</option>
                    </select>
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Допуст. изм. объёма (%)</span>
                    <input type="number" id="ex-set-volchg" value="35" min="1" max="100" step="5">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Мин. Score для алерта</span>
                    <input type="number" id="ex-set-nscore" value="65" min="0" max="100" step="5">
                </div>
            </div>
            <div class="grid-2" style="margin-top:4px;">
                <div class="toggle-row" style="padding:2px 0;"><span>BUY (BID)</span><input type="checkbox" id="ex-set-buy" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>SELL (ASK)</span><input type="checkbox" id="ex-set-sell" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Moving Wall</span><input type="checkbox" id="ex-set-f-mov" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Spoof фильтр</span><input type="checkbox" id="ex-set-f-spf" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Flash Wall</span><input type="checkbox" id="ex-set-f-fls" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Reappearing</span><input type="checkbox" id="ex-set-f-rea" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Absorption</span><input type="checkbox" id="ex-set-f-abs" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Cross-Exch.</span><input type="checkbox" id="ex-set-f-crs"></div>
                <div class="toggle-row" style="padding:2px 0;"><span>Уведомления</span><input type="checkbox" id="ex-set-n-en" checked></div>
                <div class="toggle-row" style="padding:2px 0;"><span>OBSERVING</span><input type="checkbox" id="ex-set-n-obs"></div>
            </div>
            <div class="field-group" style="margin:6px 0;">
                <span class="field-lbl">Исключённые монеты для этой биржи (через запятую)</span>
                <input type="text" id="ex-set-excl" placeholder="Напр. DOGE, SHIB">
            </div>
            <div class="grid-2" style="margin-bottom:8px;">
                <input type="text" id="ex-set-pair-sym" placeholder="Пара, напр. BTCUSDT">
                <input type="number" id="ex-set-pair-usd" placeholder="Мин. $ для пары" min="5000" step="25000">
            </div>
            <div class="grid-2">
                <button class="btn" onclick="saveSelectedExchange()">💾 Сохранить биржу</button>
                <button class="btn sec" onclick="resetSelectedExchange()">♻️ Сбросить к Global</button>
            </div>
        </div>

        <div class="setting-box">
            <label class="setting-label">🏔 Настройка Завала стакана (отдельно вкл/выкл)</label>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Сторона завала</span>
                <select id="set-zav-side">
                    <option value="BOTH">🟢🔴 Оба (BID + ASK)</option>
                    <option value="BID">🟢 Только BID (Завал снизу → LONG)</option>
                    <option value="ASK">🔴 Только ASK (Завал сверху → SHORT)</option>
                </select>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. сумма завала ($)</span>
                    <input type="number" id="set-zav-usd" value="500000" min="50000" step="50000">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Зона от цены (%)</span>
                    <input type="number" id="set-zav-dist" value="10" min="0.5" max="25" step="0.5">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. перекос BID/ASK (×)</span>
                    <input type="number" id="set-zav-imb" value="4" min="2" max="50" step="0.5">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Мин. доля от 24ч (%)</span>
                    <input type="number" id="set-zav-volshare" value="2" min="0" max="100" step="0.5">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. кол-во плотностей</span>
                    <input type="number" id="set-zav-lvls" value="4" min="2" max="30" step="1">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Выдержка (сек · 300=5м)</span>
                    <input type="number" id="set-zav-age" value="300" min="0" max="3600" step="30">
                </div>
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">1 алерт по монете раз в (ч)</span>
                <input type="number" id="set-zav-repeat" value="3" min="0.25" max="24" step="0.5">
            </div>
            <div class="field-lbl">Биржи для Завала стакана:</div>
            <div class="ex-checks" id="zav-ex-checks"></div>
            <button class="btn" style="width:100%" onclick="saveGlobalSettings()">💾 Сохранить настройки завала</button>
        </div>

        <div class="setting-box">
            <label class="setting-label">🧱 Настройка скринера плотностей (7 бирж · Фьюч + Спот)</label>
            <div class="toggle-row">
                <span>📈 Сканировать Фьючерсы</span>
                <input type="checkbox" id="set-den-futures" checked>
            </div>
            <div class="toggle-row" style="margin-bottom:8px;">
                <span>💱 Сканировать Спот</span>
                <input type="checkbox" id="set-den-spot" checked>
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Сторона стакана</span>
                <select id="set-den-side">
                    <option value="BOTH">🟢🔴 Оба (BID + ASK)</option>
                    <option value="BID">🟢 Только BID (Поддержка)</option>
                    <option value="ASK">🔴 Только ASK (Сопротивление)</option>
                </select>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Макс. дистанция (%)</span>
                    <input type="number" id="set-den-dist" value="10.0" min="0.05" max="25" step="0.5">
                </div>
                <div class="field-group">
                    <span class="field-lbl">1 алерт по монете раз в (ч)</span>
                    <input type="number" id="set-den-repeat" value="3" min="0.25" max="24" step="0.5">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. время жизни (сек · 300 = 5м)</span>
                    <input type="number" id="set-den-age" value="300" min="0" max="3600" step="30">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Мин. аномалия (× к стакану)</span>
                    <input type="number" id="set-den-ratio" value="5" min="1.5" max="100" step="0.5">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. оборот 24ч ($)</span>
                    <input type="number" id="set-den-vol24" value="500000" min="0" step="100000">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Пауза новых стенок (сек)</span>
                    <input type="number" id="set-den-cooldown" value="300" min="30" max="3600" step="30">
                </div>
            </div>
            <div class="field-lbl" style="margin-top:6px;">Пороги плотности ($) под каждую биржу (Фьючерсы / Спот):</div>
            <div id="den-thresholds-box" style="display:flex;flex-direction:column;gap:6px;margin:6px 0 8px;"></div>
            <div class="field-lbl" style="margin-top:8px;">🎯 Индивидуальные настройки под монету:</div>
            <div class="grid-2" style="margin-top:4px;">
                <input type="text" id="den-ov-coin" placeholder="Монета (напр. WIF)">
                <input type="number" id="den-ov-wall" placeholder="Мин. стенка $" value="300000" min="10000" step="10000">
            </div>
            <div class="grid-2">
                <input type="number" id="den-ov-dist" placeholder="Дист. %" value="10" min="0.05" max="25" step="0.5">
                <input type="number" id="den-ov-age" placeholder="Жизнь сек" value="300" min="0" max="3600" step="30">
            </div>
            <button class="btn sec" style="width:100%;margin-bottom:6px;" onclick="addDensityCoinOverride()">➕ Добавить настройку монеты</button>
            <div class="ban-tags" id="den-ov-list" style="margin-bottom:8px;"></div>
            <div class="field-lbl">Активные биржи для Плотностей:</div>
            <div class="ex-checks" id="den-ex-checks"></div>
            <button class="btn" style="width:100%" onclick="saveGlobalSettings()">💾 Сохранить настройки плотностей</button>
        </div>

        <div class="setting-box">
            <label class="setting-label">🤖 Полная настройка Покупаша / Продаваша</label>
            <div class="meta" style="margin-bottom:8px;">Быстрые пресеты (или задайте свои тайминги и суммы ниже):</div>
            <div class="preset-row">
                <button class="preset-btn" onclick="applyRobotPreset('scalp')">⚡ Скальп</button>
                <button class="preset-btn" onclick="applyRobotPreset('standard')">⚖️ Стандарт</button>
                <button class="preset-btn" onclick="applyRobotPreset('whale')">🐋 Крупный</button>
            </div>

            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Кого отслеживать</span>
                <select id="set-rob-side">
                    <option value="BOTH">🟢🔴 Оба (Покупаш + Продаваш)</option>
                    <option value="BUY">🟢 Только Покупаш</option>
                    <option value="SELL">🔴 Только Продаваш</option>
                </select>
            </div>

            <div class="meta" style="margin:6px 0 4px; font-weight:700; color:var(--text);">💵 По сколько покупает / продаёт</div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. 1 удар ($)</span>
                    <input type="number" id="set-rob-min-print" value="1000" min="100" step="100">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Макс. 1 удар ($ · 0 = ∞)</span>
                    <input type="number" id="set-rob-max-print" value="0" min="0" step="500">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. объём за окно ($)</span>
                    <input type="number" id="set-robot-usd" value="25000" min="2000" step="1000">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Мин. кол-во ударов</span>
                    <input type="number" id="set-rob-min-prints" value="6" min="3" max="100" step="1">
                </div>
            </div>

            <div class="meta" style="margin:8px 0 4px; font-weight:700; color:var(--text);">⏱ Тайминги работы робота</div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Окно анализа (сек)</span>
                    <input type="number" id="set-rob-window" value="25" min="5" max="120" step="5">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Пауза повтора (сек)</span>
                    <input type="number" id="set-rob-cooldown" value="180" min="15" max="3600" step="15">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. интервал ударов (сек)</span>
                    <input type="number" id="set-rob-min-int" value="0.35" min="0.1" max="60" step="0.1">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Макс. интервал ударов (сек)</span>
                    <input type="number" id="set-rob-max-int" value="6" min="0.3" max="120" step="0.5">
                </div>
            </div>

            <div class="meta" style="margin:8px 0 4px; font-weight:700; color:var(--text);">🎯 Точность и фильтр рынка</div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. перекос дельты (%)</span>
                    <input type="number" id="set-rob-dom" value="78" min="55" max="99" step="1">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Мин. оборот 24ч ($)</span>
                    <input type="number" id="set-rob-vol24" value="300000" min="0" step="100000">
                </div>
            </div>

            <div class="toggle-row" style="margin-bottom:6px;">
                <span>Строгий режим (ровный лот / ритм TWAP)</span>
                <input type="checkbox" id="set-rob-strict" checked>
            </div>

            <div class="field-lbl">Биржи для Покупаша / Продаваша:</div>
            <div class="ex-checks" id="rob-ex-checks"></div>

            <button class="btn" style="width:100%" onclick="saveGlobalSettings()">💾 Сохранить настройки роботов</button>
        </div>

        <div class="setting-box">
            <label class="setting-label">⚡ Настройка Аптиков (7 бирж · по каждой отдельно)</label>
            <div class="toggle-row" style="margin-bottom:6px;">
                <span>Блокировать тяжёлые монеты (BTC, ETH, SOL...)</span>
                <input type="checkbox" id="set-up-block-heavy">
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Направление Аптиков</span>
                <select id="set-up-side">
                    <option value="BOTH">🟢🔴 Оба (LONG + SHORT)</option>
                    <option value="LONG">🟢 Только LONG</option>
                    <option value="SHORT">🔴 Только SHORT</option>
                </select>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Зона возле границы (%)</span>
                    <input type="number" id="set-up-touch" value="0.06" min="0.01" max="2" step="0.01">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Предварительный фильтр (%)</span>
                    <input type="number" id="set-up-prefilter" value="0.12" min="0.02" max="3" step="0.02">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Макс. спред (%)</span>
                    <input type="number" id="set-up-spread" value="1.25" min="0.05" max="10" step="0.1">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Ширина стенки (%)</span>
                    <input type="number" id="set-up-band" value="0.25" min="0.05" max="3" step="0.05">
                </div>
            </div>
            <div class="grid-2">
                <div class="field-group">
                    <span class="field-lbl">Мин. стенка ($)</span>
                    <input type="number" id="set-up-min-wall" value="1000" min="0" step="500">
                </div>
                <div class="field-group">
                    <span class="field-lbl">Кулдаун аптика (сек)</span>
                    <input type="number" id="set-up-cooldown" value="180" min="10" max="3600" step="10">
                </div>
            </div>
            <div class="field-lbl">Активные биржи для Аптиков:</div>
            <div class="ex-checks" id="up-ex-checks"></div>
            <div class="field-lbl" style="margin-top:6px;">Пороги под каждую биржу (Мин. плотность $ / Мин. оборот 24ч $):</div>
            <div id="up-per-ex-box" style="display:flex;flex-direction:column;gap:6px;margin:6px 0 8px;"></div>
            <input type="hidden" id="set-vol" value="100000">
            <button class="btn" style="width:100%" onclick="saveGlobalSettings()">💾 Сохранить настройки Аптиков</button>
        </div>

        <div class="setting-box">
            <label class="setting-label">💬 Discord-канал (Webhooks)</label>
            <div class="meta" style="margin-bottom:8px;">
                В Discord: Настройки канала → Интеграции → Вебхуки → Скопировать URL. Можно указать один общий канал или два разных.
            </div>
            <div class="toggle-row">
                <span>Включить отправку в Discord</span>
                <input type="checkbox" id="set-dc-enabled" checked>
            </div>
            <div class="toggle-row">
                <span>⚡ Отправлять Аптики в Discord</span>
                <input type="checkbox" id="set-dc-upticks" checked>
            </div>
            <div class="toggle-row">
                <span>🤖 Отправлять Покупаш / Продаваш в Discord</span>
                <input type="checkbox" id="set-dc-robots" checked>
            </div>
            <div class="toggle-row">
                <span>🧱 Отправлять Плотности в Discord</span>
                <input type="checkbox" id="set-dc-densities" checked>
            </div>
            <div class="toggle-row" style="margin-bottom:8px;">
                <span>🏔 Отправлять Завал стакана в Discord</span>
                <input type="checkbox" id="set-dc-zaval" checked>
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Webhook URL для Аптиков (или общий канал)</span>
                <input type="text" id="set-dc-up-url" placeholder="https://discord.com/api/webhooks/...">
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Webhook URL для Роботов (отдельный канал · если пусто — шлёт в верхний)</span>
                <input type="text" id="set-dc-rob-url" placeholder="https://discord.com/api/webhooks/...">
            </div>
            <div class="field-group" style="margin-bottom:8px;">
                <span class="field-lbl">Webhook URL для Плотностей (отдельный канал · если пусто — шлёт в верхний)</span>
                <input type="text" id="set-dc-den-url" placeholder="https://discord.com/api/webhooks/...">
            </div>
            <div class="field-group" style="margin-bottom:10px;">
                <span class="field-lbl">Webhook URL для Завала стакана (опционально · если пусто — шлёт в Плотности)</span>
                <input type="text" id="set-dc-zav-url" placeholder="https://discord.com/api/webhooks/...">
            </div>
            <div class="grid-2">
                <button class="btn" onclick="saveGlobalSettings()">💾 Сохранить Discord</button>
                <button class="btn sec" onclick="testDiscord()">🧪 Тест Discord</button>
            </div>
        </div>

        <div class="setting-box">
            <label class="setting-label">🔊 Звук и голосовые алерты</label>
            <div class="toggle-row">
                <span>Убрать весь звук (Mute)</span>
                <input type="checkbox" id="set-mute" onchange="toggleMute(this.checked)">
            </div>
            <div class="toggle-row">
                <span>Озвучка Аптиков (LONG / SHORT + плотность)</span>
                <input type="checkbox" id="snd-uptick" checked onchange="saveLocalPrefs()">
            </div>
            <div class="toggle-row">
                <span>Озвучка Покупаш / Продаваш</span>
                <input type="checkbox" id="snd-robot" checked onchange="saveLocalPrefs()">
            </div>
            <div class="grid-2" style="margin-top:6px;">
                <button class="btn sec" onclick="speakText('Аптик на бирже Бинанс. Виф. Лонг. Плотность 140 тысяч')">▶ Тест Аптик</button>
                <button class="btn sec" onclick="speakText('Покупаш на бирже Байбит. Суи. 45 тысяч долларов')">▶ Тест Покупаш</button>
            </div>
        </div>

        <div class="setting-box">
            <label class="setting-label">🐯 Tiger.Trade (авто-открытие)</label>
            <div class="toggle-row">
                <span>Авто-открывать Аптики</span>
                <input type="checkbox" id="tiger-auto-up" onchange="saveLocalPrefs()">
            </div>
            <div class="toggle-row">
                <span>Авто-открывать Покупаш / Продаваш</span>
                <input type="checkbox" id="tiger-auto-rob" onchange="saveLocalPrefs()">
            </div>
            <div class="toggle-row">
                <span>Режим Tiger Broker</span>
                <input type="checkbox" id="tiger-broker" onchange="saveLocalPrefs()">
            </div>
            <div class="grid-2" style="margin-top:6px;">
                <div class="field-group">
                    <span class="field-lbl">Группа линковки (1–8)</span>
                    <input type="number" id="tiger-group" value="1" min="1" max="8" onchange="saveLocalPrefs()">
                </div>
                <div class="field-group" style="justify-content:flex-end;">
                    <button class="btn sec" onclick="connectTiger(true)">Переподключить</button>
                </div>
            </div>
        </div>

        <div class="setting-box">
            <label class="setting-label">🚫 Убрать монеты (личный чёрный список)</label>
            <div class="grid-2">
                <input type="text" id="ban-input" placeholder="Тикер, напр. WIF">
                <select id="ban-scope">
                    <option value="ALL">Отовсюду</option>
                    <option value="DENSITY">Только Плотности</option>
                    <option value="UPTICK">Только Аптики</option>
                    <option value="ROBOT">Только Роботы</option>
                </select>
            </div>
            <button class="btn" style="width:100%" onclick="addBannedFromInput()">Скрыть монету</button>
            <div class="ban-tags" id="banned-list"></div>
        </div>
    </div>

    <!-- МОДАЛКА СКРЫТИЯ МОНЕТЫ -->
    <div id="ban-modal-bg" class="modal-bg" onclick="closeBanModal()">
        <div class="modal" onclick="event.stopPropagation()">
            <div style="font-weight:800;font-size:15px;">🚫 Скрыть <span id="ban-modal-coin"></span></div>
            <div class="meta">Откуда убрать сигналы по этой монете?</div>
            <button class="btn sec" onclick="confirmBanModal('DENSITY')">🧱 Только из Плотностей</button>
            <button class="btn sec" onclick="confirmBanModal('UPTICK')">⚡ Только из Аптиков</button>
            <button class="btn sec" onclick="confirmBanModal('ROBOT')">🤖 Только из Покупаш / Продаваш</button>
            <button class="btn" style="background:var(--short)" onclick="confirmBanModal('ALL')">🚫 Отовсюду</button>
            <button class="btn sec" onclick="closeBanModal()">Отмена</button>
        </div>
    </div>

    <div id="toast" class="toast"></div>

    <script>
        const tg = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;
        if (tg) { tg.ready(); tg.expand(); }
        const userId = (tg && tg.initDataUnsafe && tg.initDataUnsafe.user && tg.initDataUnsafe.user.id)
            ? Number(tg.initDataUnsafe.user.id)
            : Number(new URLSearchParams(location.search).get('user_id') || 0);

        const UPTICK_EXCHANGES = ['Binance', 'Bybit', 'OKX', 'Bitget', 'Gate', 'KuCoin', 'Aster'];
        const ROBOT_EXCHANGES = ['Binance', 'BinanceAlpha', 'Bybit', 'OKX', 'Bitget', 'Gate', 'Aster', 'KuCoin'];
        const DENSITY_EXCHANGES = ['Binance', 'BinanceAlpha', 'Bybit', 'OKX', 'Bitget', 'Gate', 'KuCoin', 'Aster'];
        const DEFAULT_DEN_THRESHOLDS = {
            Binance:      { futures: 900000, spot: 500000 },
            BinanceAlpha: { futures: 300000, spot: 300000 },
            Bybit:        { futures: 900000, spot: 500000 },
            OKX:          { futures: 900000, spot: 500000 },
            Bitget:       { futures: 300000, spot: 300000 },
            Gate:         { futures: 300000, spot: 300000 },
            KuCoin:       { futures: 300000, spot: 300000 },
            Aster:        { futures: 300000, spot: 300000 }
        };
        const EX_VOICE = {
            Binance: 'Бинанс', BinanceAlpha: 'Бинанс Альфа', Bybit: 'Байбит', OKX: 'Окэкс',
            Bitget: 'Битгет', Gate: 'Гейт', KuCoin: 'Кукоин', Aster: 'Астер'
        };

        let activeTab = 'upticks';
        let upExFilter = 'ALL';
        let robExFilter = 'ALL';
        let denExFilter = 'ALL';
        let zavExFilter = 'ALL';
        let isMuted = false;
        let enableUpticks = true;
        let enableRobots = true;
        let enableDensities = true;
        let enableZaval = true;
        let cachedUpticks = [];
        let cachedActiveUp = [];
        let cachedRobots = [];
        let cachedActiveRob = [];
        let cachedDensities = [];
        let cachedActiveDen = [];
        let cachedZavals = [];
        let cachedActiveZav = [];
        let userBannedCoins = {};
        let selectedUptickExchanges = [...UPTICK_EXCHANGES];
        let selectedRobotExchanges = [...ROBOT_EXCHANGES];
        let selectedDensityExchanges = [...DENSITY_EXCHANGES];
        let selectedZavalExchanges = ['BinanceAlpha', 'Aster', 'Bitget', 'KuCoin'];
        let densityCoinOverrides = {};
        let settingsInitialized = false;
        let lastUptickId = 0;
        let lastRobotId = 0;
        let lastDensityId = 0;
        let firstLoadDone = false;
        let tigerWs = null;
        let pendingBanCoin = '';

        function showToast(msg) {
            const t = document.getElementById('toast');
            t.textContent = msg;
            t.classList.add('show');
            clearTimeout(window._toastTimer);
            window._toastTimer = setTimeout(() => t.classList.remove('show'), 2400);
        }

        function fmtUsd(v) {
            const n = Number(v || 0);
            if (n >= 1e6) return '$' + (n / 1e6).toFixed(2) + 'M';
            if (n >= 1e3) return '$' + Math.round(n / 1e3) + 'K';
            return '$' + Math.round(n);
        }

        function fmtUsdVoice(v) {
            const n = Number(v || 0);
            if (n >= 1e6) return (n / 1e6).toFixed(1).replace('.', ' и ') + ' миллиона';
            if (n >= 1e3) return Math.round(n / 1e3) + ' тысяч';
            return Math.round(n) + ' долларов';
        }

        function baseCoin(sym) {
            return String(sym || '').toUpperCase().replace(/(-USDT-SWAP|_USDT|USDT|USDC)$/i, '').replace(/^(1000000|10000|1000)/, '');
        }

        function speakText(text) {
            if (isMuted) return;
            try {
                if ('speechSynthesis' in window) {
                    window.speechSynthesis.cancel();
                    const u = new SpeechSynthesisUtterance(text);
                    u.lang = 'ru-RU';
                    u.rate = 1.08;
                    window.speechSynthesis.speak(u);
                }
            } catch {}
        }

        function updateMuteUI() {
            const btn = document.getElementById('mute-btn');
            const chk = document.getElementById('set-mute');
            if (chk) chk.checked = isMuted;
            if (btn) {
                btn.className = 'chip-btn ' + (isMuted ? 'muted' : 'active');
                btn.textContent = isMuted ? '🔇 Выкл' : '🔊 Звук';
            }
        }

        function toggleMute(forceVal) {
            isMuted = typeof forceVal === 'boolean' ? forceVal : !isMuted;
            if (isMuted && 'speechSynthesis' in window) {
                try { window.speechSynthesis.cancel(); } catch {}
            }
            updateMuteUI();
            saveLocalPrefs();
            showToast(isMuted ? '🔇 Звук выключен' : '🔊 Звук включён');
        }

        function updateFeatureUI() {
            const upP = document.getElementById('pill-upticks');
            const robP = document.getElementById('pill-robots');
            const denP = document.getElementById('pill-densities');
            const zavP = document.getElementById('pill-zaval');
            upP.classList.toggle('on', enableUpticks);
            robP.classList.toggle('on', enableRobots);
            if (denP) denP.classList.toggle('on', enableDensities);
            if (zavP) zavP.classList.toggle('on', enableZaval);
            document.getElementById('pill-up-st').textContent = enableUpticks ? 'ON' : 'OFF';
            document.getElementById('pill-rob-st').textContent = enableRobots ? 'ON' : 'OFF';
            const denSt = document.getElementById('pill-den-st');
            if (denSt) denSt.textContent = enableDensities ? 'ON' : 'OFF';
            const zavSt = document.getElementById('pill-zav-st');
            if (zavSt) zavSt.textContent = enableZaval ? 'ON' : 'OFF';
            document.getElementById('set-en-upticks').checked = enableUpticks;
            document.getElementById('set-en-robots').checked = enableRobots;
            const denChk = document.getElementById('set-en-densities');
            if (denChk) denChk.checked = enableDensities;
            const zavChk = document.getElementById('set-en-zaval');
            if (zavChk) zavChk.checked = enableZaval;
        }

        function quickToggleFeature(which) {
            if (which === 'upticks') {
                enableUpticks = !enableUpticks;
                document.getElementById('set-en-upticks').checked = enableUpticks;
            } else if (which === 'robots') {
                enableRobots = !enableRobots;
                document.getElementById('set-en-robots').checked = enableRobots;
            } else if (which === 'zaval') {
                enableZaval = !enableZaval;
                document.getElementById('set-en-zaval').checked = enableZaval;
            } else {
                enableDensities = !enableDensities;
                document.getElementById('set-en-densities').checked = enableDensities;
            }
            updateFeatureUI();
            saveGlobalSettings(true);
        }

        function switchTab(name) {
            activeTab = name;
            ['upticks', 'robots', 'densities', 'zaval', 'settings'].forEach(t => {
                const pan = document.getElementById('tab-' + t);
                const btn = document.getElementById('btn-tab-' + t);
                if (pan) pan.classList.toggle('active', t === name);
                if (btn) btn.classList.toggle('active', t === name);
            });
        }

        function renderExFilters() {
            document.getElementById('uptick-ex-filters').innerHTML = ['ALL', ...UPTICK_EXCHANGES].map(ex =>
                `<button class="f-pill ${upExFilter === ex ? 'active' : ''}" onclick="setUpFilter('${ex}')">${ex === 'ALL' ? 'Все' : ex}</button>`
            ).join('');
            document.getElementById('robot-ex-filters').innerHTML = ['ALL', ...ROBOT_EXCHANGES].map(ex =>
                `<button class="f-pill ${robExFilter === ex ? 'active' : ''}" onclick="setRobFilter('${ex}')">${ex === 'ALL' ? 'Все' : ex}</button>`
            ).join('');
            const denF = document.getElementById('density-ex-filters');
            if (denF) {
                denF.innerHTML = ['ALL', ...DENSITY_EXCHANGES].map(ex =>
                    `<button class="f-pill ${denExFilter === ex ? 'active' : ''}" onclick="setDenFilter('${ex}')">${ex === 'ALL' ? 'Все' : ex}</button>`
                ).join('');
            }
            const zavF = document.getElementById('zaval-ex-filters');
            if (zavF) {
                zavF.innerHTML = ['ALL', ...DENSITY_EXCHANGES].map(ex =>
                    `<button class="f-pill ${zavExFilter === ex ? 'active' : ''}" onclick="setZavFilter('${ex}')">${ex === 'ALL' ? 'Все' : ex}</button>`
                ).join('');
            }
        }

        function setUpFilter(ex) { upExFilter = ex; renderExFilters(); renderUpticks(); }
        function setRobFilter(ex) { robExFilter = ex; renderExFilters(); renderRobots(); }
        function setDenFilter(ex) { denExFilter = ex; renderExFilters(); renderDensities(); }
        function setZavFilter(ex) { zavExFilter = ex; renderExFilters(); renderZavals(); }

        function renderUptickExChecks() {
            const box = document.getElementById('up-ex-checks');
            if (!box) return;
            box.innerHTML = UPTICK_EXCHANGES.map(ex => {
                const on = selectedUptickExchanges.includes(ex);
                return `<button type="button" class="ex-chk ${on ? 'on' : ''}" onclick="toggleUptickEx('${ex}')">${ex}</button>`;
            }).join('');
        }

        function toggleUptickEx(ex) {
            if (selectedUptickExchanges.includes(ex)) {
                if (selectedUptickExchanges.length <= 1) {
                    showToast('Оставьте хотя бы 1 биржу');
                    return;
                }
                selectedUptickExchanges = selectedUptickExchanges.filter(x => x !== ex);
            } else {
                selectedUptickExchanges.push(ex);
            }
            renderUptickExChecks();
        }

        function renderUptickPerExInputs(peMap) {
            const box = document.getElementById('up-per-ex-box');
            if (!box) return;
            box.innerHTML = UPTICK_EXCHANGES.map(ex => {
                const cur = (peMap && peMap[ex]) ? peMap[ex] : { min_wall_usd: 1000, min_vol24h: 100000 };
                return `<div style="display:grid;grid-template-columns:68px 1fr 1fr;gap:6px;align-items:center;">
                    <span style="font-size:12px;font-weight:700;">${ex}</span>
                    <input type="number" id="up-pe-wall-${ex}" value="${cur.min_wall_usd ?? 1000}" min="0" step="500" placeholder="Плотн. $">
                    <input type="number" id="up-pe-vol-${ex}" value="${cur.min_vol24h ?? 100000}" min="0" step="50000" placeholder="24ч $">
                </div>`;
            }).join('');
        }

        function readUptickConfigFromUI() {
            const per_exchange = {};
            UPTICK_EXCHANGES.forEach(ex => {
                const wEl = document.getElementById('up-pe-wall-' + ex);
                const vEl = document.getElementById('up-pe-vol-' + ex);
                per_exchange[ex] = {
                    min_wall_usd: Number(wEl ? wEl.value : 1000),
                    min_vol24h: Number(vEl ? vEl.value : 100000)
                };
            });
            return {
                exchanges: [...selectedUptickExchanges],
                side_mode: document.getElementById('set-up-side') ? document.getElementById('set-up-side').value : 'BOTH',
                block_heavy: document.getElementById('set-up-block-heavy') ? document.getElementById('set-up-block-heavy').checked : false,
                touch_pct: Number(document.getElementById('set-up-touch') ? document.getElementById('set-up-touch').value : 0.06),
                prefilter_pct: Number(document.getElementById('set-up-prefilter') ? document.getElementById('set-up-prefilter').value : 0.12),
                max_spread_pct: Number(document.getElementById('set-up-spread') ? document.getElementById('set-up-spread').value : 1.25),
                wall_band_pct: Number(document.getElementById('set-up-band') ? document.getElementById('set-up-band').value : 0.25),
                min_wall_usd: Number(document.getElementById('set-up-min-wall') ? document.getElementById('set-up-min-wall').value : 1000),
                cooldown_sec: Number(document.getElementById('set-up-cooldown') ? document.getElementById('set-up-cooldown').value : 180),
                per_exchange
            };
        }

        function applyUptickConfigToUI(c) {
            if (!c) return;
            if (document.getElementById('set-up-side')) document.getElementById('set-up-side').value = c.side_mode || 'BOTH';
            if (document.getElementById('set-up-block-heavy')) document.getElementById('set-up-block-heavy').checked = Boolean(c.block_heavy);
            if (document.getElementById('set-up-touch')) document.getElementById('set-up-touch').value = c.touch_pct ?? 0.06;
            if (document.getElementById('set-up-prefilter')) document.getElementById('set-up-prefilter').value = c.prefilter_pct ?? 0.12;
            if (document.getElementById('set-up-spread')) document.getElementById('set-up-spread').value = c.max_spread_pct ?? 1.25;
            if (document.getElementById('set-up-band')) document.getElementById('set-up-band').value = c.wall_band_pct ?? 0.25;
            if (document.getElementById('set-up-min-wall')) document.getElementById('set-up-min-wall').value = c.min_wall_usd ?? 1000;
            if (document.getElementById('set-up-cooldown')) document.getElementById('set-up-cooldown').value = c.cooldown_sec ?? 180;
            if (Array.isArray(c.exchanges) && c.exchanges.length) {
                selectedUptickExchanges = c.exchanges.filter(e => UPTICK_EXCHANGES.includes(e));
                if (!selectedUptickExchanges.length) selectedUptickExchanges = [...UPTICK_EXCHANGES];
            }
            renderUptickExChecks();
            renderUptickPerExInputs(c.per_exchange || {});
        }

        function renderDensityExChecks() {
            const box = document.getElementById('den-ex-checks');
            if (!box) return;
            box.innerHTML = DENSITY_EXCHANGES.map(ex => {
                const on = selectedDensityExchanges.includes(ex);
                return `<button type="button" class="ex-chk ${on ? 'on' : ''}" onclick="toggleDensityEx('${ex}')">${ex}</button>`;
            }).join('');
        }

        function toggleDensityEx(ex) {
            if (selectedDensityExchanges.includes(ex)) {
                if (selectedDensityExchanges.length <= 1) {
                    showToast('Оставьте хотя бы 1 биржу');
                    return;
                }
                selectedDensityExchanges = selectedDensityExchanges.filter(x => x !== ex);
            } else {
                selectedDensityExchanges.push(ex);
            }
            renderDensityExChecks();
        }

        function renderDensityThresholdInputs(thMap) {
            const box = document.getElementById('den-thresholds-box');
            if (!box) return;
            const src = thMap || DEFAULT_DEN_THRESHOLDS;
            box.innerHTML = DENSITY_EXCHANGES.map(ex => {
                const cur = (src && src[ex]) ? src[ex] : DEFAULT_DEN_THRESHOLDS[ex];
                return `<div style="display:grid;grid-template-columns:72px 1fr 1fr;gap:6px;align-items:center;">
                    <span style="font-size:12px;font-weight:700;">${ex}</span>
                    <input type="number" id="den-th-fut-${ex}" value="${cur.futures ?? 300000}" min="10000" step="50000" placeholder="Фьюч $">
                    <input type="number" id="den-th-spot-${ex}" value="${cur.spot ?? 300000}" min="10000" step="50000" placeholder="Спот $">
                </div>`;
            }).join('');
        }

        function renderDensityOverrides() {
            const box = document.getElementById('den-ov-list');
            if (!box) return;
            const entries = Object.entries(densityCoinOverrides || {});
            if (!entries.length) {
                box.innerHTML = '<div class="meta">Индивидуальных монет нет</div>';
                return;
            }
            box.innerHTML = entries.map(([c, ov]) =>
                `<span class="ban-tag" style="background:rgba(59,130,246,0.16);border-color:rgba(59,130,246,0.4);">` +
                `${c}: ${fmtUsd(ov.min_wall_usd)} · ${ov.max_dist_pct}% · ${ov.min_age_sec}с ` +
                `<button onclick="removeDensityCoinOverride('${c}')">✕</button></span>`
            ).join('');
        }

        function addDensityCoinOverride() {
            const inp = document.getElementById('den-ov-coin');
            const coin = baseCoin(inp.value);
            if (!coin) { showToast('Введите тикер монеты'); return; }
            densityCoinOverrides[coin] = {
                min_wall_usd: Number(document.getElementById('den-ov-wall').value || 300000),
                max_dist_pct: Number(document.getElementById('den-ov-dist').value || 10),
                min_age_sec: Number(document.getElementById('den-ov-age').value || 300)
            };
            inp.value = '';
            renderDensityOverrides();
            saveGlobalSettings();
        }

        function removeDensityCoinOverride(coin) {
            delete densityCoinOverrides[coin];
            renderDensityOverrides();
            saveGlobalSettings();
        }

        function readDensityConfigFromUI() {
            const thresholds = {};
            DENSITY_EXCHANGES.forEach(ex => {
                const fEl = document.getElementById('den-th-fut-' + ex);
                const sEl = document.getElementById('den-th-spot-' + ex);
                thresholds[ex] = {
                    futures: Number(fEl ? fEl.value : DEFAULT_DEN_THRESHOLDS[ex].futures),
                    spot: Number(sEl ? sEl.value : DEFAULT_DEN_THRESHOLDS[ex].spot)
                };
            });
            return {
                max_dist_pct: Number(document.getElementById('set-den-dist').value || 10.0),
                min_age_sec: Number(document.getElementById('set-den-age').value || 300),
                min_ratio: Number(document.getElementById('set-den-ratio').value || 5),
                min_vol24h: Number(document.getElementById('set-den-vol24').value || 500000),
                repeat_hours: Number(document.getElementById('set-den-repeat').value || 3),
                cooldown_sec: Number(document.getElementById('set-den-cooldown').value || 300),
                side_mode: document.getElementById('set-den-side').value || 'BOTH',
                enable_futures: document.getElementById('set-den-futures').checked,
                enable_spot: document.getElementById('set-den-spot').checked,
                exchanges: [...selectedDensityExchanges],
                thresholds,
                coin_overrides: { ...densityCoinOverrides }
            };
        }

        function updateDensitySummary() {
            const c = readDensityConfigFromUI();
            const el = document.getElementById('density-cfg-summary');
            if (el) {
                const mk = (c.enable_futures && c.enable_spot) ? 'Фьюч+Спот' : (c.enable_futures ? 'Фьюч' : 'Спот');
                el.textContent = `${mk} · Дист ≤${c.max_dist_pct}% · Жизнь ≥${c.min_age_sec}с · Повтор ${c.repeat_hours}ч`;
            }
        }

        function applyDensityConfigToUI(c) {
            if (!c) return;
            document.getElementById('set-den-dist').value = c.max_dist_pct ?? 10.0;
            document.getElementById('set-den-age').value = c.min_age_sec ?? 300;
            document.getElementById('set-den-ratio').value = c.min_ratio ?? 5;
            document.getElementById('set-den-vol24').value = c.min_vol24h ?? 500000;
            document.getElementById('set-den-repeat').value = c.repeat_hours ?? 3;
            document.getElementById('set-den-cooldown').value = c.cooldown_sec ?? 300;
            document.getElementById('set-den-side').value = c.side_mode || 'BOTH';
            document.getElementById('set-den-futures').checked = c.enable_futures !== false;
            document.getElementById('set-den-spot').checked = c.enable_spot !== false;
            if (Array.isArray(c.exchanges) && c.exchanges.length) {
                selectedDensityExchanges = c.exchanges.filter(e => DENSITY_EXCHANGES.includes(e));
                if (!selectedDensityExchanges.length) selectedDensityExchanges = [...DENSITY_EXCHANGES];
            }
            densityCoinOverrides = (c.coin_overrides && typeof c.coin_overrides === 'object') ? { ...c.coin_overrides } : {};
            renderDensityThresholdInputs(c.thresholds || DEFAULT_DEN_THRESHOLDS);
            renderDensityOverrides();
            renderDensityExChecks();
            updateDensitySummary();
        }

        function renderRobotExChecks() {
            const box = document.getElementById('rob-ex-checks');
            if (!box) return;
            box.innerHTML = ROBOT_EXCHANGES.map(ex => {
                const on = selectedRobotExchanges.includes(ex);
                return `<button type="button" class="ex-chk ${on ? 'on' : ''}" onclick="toggleRobotEx('${ex}')">${ex}</button>`;
            }).join('');
        }

        function toggleRobotEx(ex) {
            if (selectedRobotExchanges.includes(ex)) {
                if (selectedRobotExchanges.length <= 1) {
                    showToast('Оставьте хотя бы 1 биржу');
                    return;
                }
                selectedRobotExchanges = selectedRobotExchanges.filter(x => x !== ex);
            } else {
                selectedRobotExchanges.push(ex);
            }
            renderRobotExChecks();
        }

        function readRobotConfigFromUI() {
            return {
                window_sec: Number(document.getElementById('set-rob-window').value || 25),
                min_print_usd: Number(document.getElementById('set-rob-min-print').value || 1000),
                max_print_usd: Number(document.getElementById('set-rob-max-print').value || 0),
                min_total_usd: Number(document.getElementById('set-robot-usd').value || 25000),
                min_prints: Number(document.getElementById('set-rob-min-prints').value || 6),
                min_interval_sec: Number(document.getElementById('set-rob-min-int').value || 0.35),
                max_interval_sec: Number(document.getElementById('set-rob-max-int').value || 6),
                min_dominance: Number(document.getElementById('set-rob-dom').value || 78),
                min_vol24h: Number(document.getElementById('set-rob-vol24').value || 300000),
                cooldown_sec: Number(document.getElementById('set-rob-cooldown').value || 180),
                side_mode: document.getElementById('set-rob-side').value || 'BOTH',
                strict_pattern: document.getElementById('set-rob-strict').checked,
                exchanges: [...selectedRobotExchanges]
            };
        }

        function renderZavalExChecks() {
            const box = document.getElementById('zav-ex-checks');
            if (!box) return;
            box.innerHTML = DENSITY_EXCHANGES.map(ex => {
                const on = selectedZavalExchanges.includes(ex);
                return `<button type="button" class="ex-chk ${on ? 'on' : ''}" onclick="toggleZavalEx('${ex}')">${ex}</button>`;
            }).join('');
        }

        function toggleZavalEx(ex) {
            if (selectedZavalExchanges.includes(ex)) {
                if (selectedZavalExchanges.length <= 1) {
                    showToast('Оставьте хотя бы 1 биржу');
                    return;
                }
                selectedZavalExchanges = selectedZavalExchanges.filter(x => x !== ex);
            } else {
                selectedZavalExchanges.push(ex);
            }
            renderZavalExChecks();
        }

        function updateZavalSummary() {
            const c = readZavalConfigFromUI();
            const el = document.getElementById('zaval-cfg-summary');
            if (el) {
                el.textContent = `Сумма ≥${fmtUsd(c.min_total_usd)} · Дист ≤${c.max_dist_pct}% · ×${c.min_imbalance} · ${c.min_age_sec}с · ${c.exchanges.length} бирж`;
            }
        }

        function readZavalConfigFromUI() {
            return {
                min_total_usd: Number(document.getElementById('set-zav-usd').value || 500000),
                max_dist_pct: Number(document.getElementById('set-zav-dist').value || 10),
                min_imbalance: Number(document.getElementById('set-zav-imb').value || 4),
                min_vol_share_pct: Number(document.getElementById('set-zav-volshare').value || 2),
                min_levels: Number(document.getElementById('set-zav-lvls').value || 4),
                min_age_sec: Number(document.getElementById('set-zav-age').value || 300),
                repeat_hours: Number(document.getElementById('set-zav-repeat').value || 3),
                side_mode: document.getElementById('set-zav-side').value || 'BOTH',
                exchanges: [...selectedZavalExchanges]
            };
        }

        function applyZavalConfigToUI(c) {
            if (!c) return;
            document.getElementById('set-zav-usd').value = c.min_total_usd ?? 500000;
            document.getElementById('set-zav-dist').value = c.max_dist_pct ?? 10;
            document.getElementById('set-zav-imb').value = c.min_imbalance ?? 4;
            document.getElementById('set-zav-volshare').value = c.min_vol_share_pct ?? 2;
            document.getElementById('set-zav-lvls').value = c.min_levels ?? 4;
            document.getElementById('set-zav-age').value = c.min_age_sec ?? 300;
            document.getElementById('set-zav-repeat').value = c.repeat_hours ?? 3;
            document.getElementById('set-zav-side').value = c.side_mode || 'BOTH';
            if (Array.isArray(c.exchanges) && c.exchanges.length) {
                selectedZavalExchanges = c.exchanges.filter(e => DENSITY_EXCHANGES.includes(e));
                if (!selectedZavalExchanges.length) selectedZavalExchanges = ['BinanceAlpha', 'Aster', 'Bitget', 'KuCoin'];
            }
            renderZavalExChecks();
            updateZavalSummary();
        }

        function readDiscordConfigFromUI() {
            return {
                enabled: document.getElementById('set-dc-enabled').checked,
                send_upticks: document.getElementById('set-dc-upticks').checked,
                send_robots: document.getElementById('set-dc-robots').checked,
                send_densities: document.getElementById('set-dc-densities').checked,
                send_zaval: document.getElementById('set-dc-zaval').checked,
                uptick_webhook: (document.getElementById('set-dc-up-url').value || '').trim(),
                robot_webhook: (document.getElementById('set-dc-rob-url').value || '').trim(),
                density_webhook: (document.getElementById('set-dc-den-url').value || '').trim(),
                zaval_webhook: (document.getElementById('set-dc-zav-url').value || '').trim()
            };
        }

        function applyDiscordConfigToUI(cfg) {
            if (!cfg) return;
            document.getElementById('set-dc-enabled').checked = cfg.enabled !== false;
            document.getElementById('set-dc-upticks').checked = cfg.send_upticks !== false;
            document.getElementById('set-dc-robots').checked = cfg.send_robots !== false;
            document.getElementById('set-dc-densities').checked = cfg.send_densities !== false;
            document.getElementById('set-dc-zaval').checked = cfg.send_zaval !== false;
            document.getElementById('set-dc-up-url').value = cfg.uptick_webhook || '';
            document.getElementById('set-dc-rob-url').value = cfg.robot_webhook || '';
            document.getElementById('set-dc-den-url').value = cfg.density_webhook || '';
            document.getElementById('set-dc-zav-url').value = cfg.zaval_webhook || '';
        }

        async function testDiscord() {
            const dcfg = readDiscordConfigFromUI();
            try {
                const res = await fetch('/api/discord/test', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ user_id: userId, discord_config: dcfg })
                });
                const out = await res.json();
                showToast(out.ok ? '✅ Тест отправлен в Discord!' : ('❌ ' + (out.detail || 'Ошибка Discord')));
            } catch {
                showToast('❌ Ошибка проверки Discord');
            }
        }

        function applyRobotConfigToUI(cfg) {
            if (!cfg) return;
            document.getElementById('set-rob-window').value = cfg.window_sec ?? 25;
            document.getElementById('set-rob-min-print').value = cfg.min_print_usd ?? 1000;
            document.getElementById('set-rob-max-print').value = cfg.max_print_usd ?? 0;
            document.getElementById('set-robot-usd').value = cfg.min_total_usd ?? 25000;
            document.getElementById('set-rob-min-prints').value = cfg.min_prints ?? 6;
            document.getElementById('set-rob-min-int').value = cfg.min_interval_sec ?? 0.35;
            document.getElementById('set-rob-max-int').value = cfg.max_interval_sec ?? 6;
            document.getElementById('set-rob-dom').value = cfg.min_dominance ?? 78;
            document.getElementById('set-rob-vol24').value = cfg.min_vol24h ?? 300000;
            document.getElementById('set-rob-cooldown').value = cfg.cooldown_sec ?? 180;
            document.getElementById('set-rob-side').value = cfg.side_mode || 'BOTH';
            document.getElementById('set-rob-strict').checked = cfg.strict_pattern !== false;
            if (Array.isArray(cfg.exchanges) && cfg.exchanges.length) {
                selectedRobotExchanges = cfg.exchanges.filter(e => ROBOT_EXCHANGES.includes(e));
                if (!selectedRobotExchanges.length) selectedRobotExchanges = [...ROBOT_EXCHANGES];
            }
            renderRobotExChecks();
            renderZavalExChecks();
            updateRobotSummary();
        }

        function updateRobotSummary() {
            const c = readRobotConfigFromUI();
            const lotTxt = c.max_print_usd > 0
                ? `${fmtUsd(c.min_print_usd)}–${fmtUsd(c.max_print_usd)}`
                : `${fmtUsd(c.min_print_usd)}+`;
            const sideBadge = c.side_mode === 'BUY' ? '🟢 ' : (c.side_mode === 'SELL' ? '🔴 ' : '');
            const el = document.getElementById('robot-cfg-summary');
            if (el) {
                el.innerHTML = `${sideBadge}Окно <b>${c.window_sec}с</b> · Удар <b>${lotTxt}</b> · <b>${c.min_interval_sec}–${c.max_interval_sec}с</b> · ≥<b>${c.min_prints}</b> шт · ≥<b>${fmtUsd(c.min_total_usd)}</b>`;
            }
        }

        function applyRobotPreset(name) {
            const presets = {
                scalp: {
                    window_sec: 15, min_print_usd: 500, max_print_usd: 15000, min_total_usd: 10000,
                    min_prints: 5, min_interval_sec: 0.25, max_interval_sec: 3.0, min_dominance: 75,
                    min_vol24h: 200000, cooldown_sec: 90, side_mode: 'BOTH', strict_pattern: true,
                    exchanges: [...ROBOT_EXCHANGES]
                },
                standard: {
                    window_sec: 25, min_print_usd: 1000, max_print_usd: 0, min_total_usd: 25000,
                    min_prints: 6, min_interval_sec: 0.35, max_interval_sec: 6.0, min_dominance: 78,
                    min_vol24h: 300000, cooldown_sec: 180, side_mode: 'BOTH', strict_pattern: true,
                    exchanges: [...ROBOT_EXCHANGES]
                },
                whale: {
                    window_sec: 60, min_print_usd: 3000, max_print_usd: 0, min_total_usd: 80000,
                    min_prints: 8, min_interval_sec: 1.0, max_interval_sec: 15.0, min_dominance: 80,
                    min_vol24h: 1000000, cooldown_sec: 300, side_mode: 'BOTH', strict_pattern: true,
                    exchanges: [...ROBOT_EXCHANGES]
                }
            };
            if (presets[name]) {
                applyRobotConfigToUI(presets[name]);
                saveGlobalSettings();
            }
        }

        function loadLocalPrefs() {
            try {
                const p = JSON.parse(localStorage.getItem('uptick_prefs_v4') || '{}');
                if (typeof p.muted === 'boolean') isMuted = p.muted;
                if (typeof p.sndUp === 'boolean') document.getElementById('snd-uptick').checked = p.sndUp;
                if (typeof p.sndRob === 'boolean') document.getElementById('snd-robot').checked = p.sndRob;
                if (typeof p.autoUp === 'boolean') document.getElementById('tiger-auto-up').checked = p.autoUp;
                if (typeof p.autoRob === 'boolean') document.getElementById('tiger-auto-rob').checked = p.autoRob;
                if (typeof p.broker === 'boolean') document.getElementById('tiger-broker').checked = p.broker;
                if (typeof p.enUp === 'boolean') enableUpticks = p.enUp;
                if (typeof p.enRob === 'boolean') enableRobots = p.enRob;
                if (p.group) document.getElementById('tiger-group').value = p.group;
                if (p.robotCfg) applyRobotConfigToUI(p.robotCfg);
            } catch {}
            renderRobotExChecks();
            renderZavalExChecks();
            updateRobotSummary();
            updateMuteUI();
            updateFeatureUI();
        }

        function saveLocalPrefs() {
            localStorage.setItem('uptick_prefs_v4', JSON.stringify({
                muted: isMuted,
                sndUp: document.getElementById('snd-uptick').checked,
                sndRob: document.getElementById('snd-robot').checked,
                autoUp: document.getElementById('tiger-auto-up').checked,
                autoRob: document.getElementById('tiger-auto-rob').checked,
                broker: document.getElementById('tiger-broker').checked,
                enUp: enableUpticks,
                enRob: enableRobots,
                group: document.getElementById('tiger-group').value,
                robotCfg: readRobotConfigFromUI()
            }));
        }

        function connectTiger(manual = false) {
            const btn = document.getElementById('tiger-btn');
            try {
                if (tigerWs && tigerWs.readyState === 1) {
                    if (manual) showToast('🐯 Tiger.Trade уже подключён');
                    return;
                }
                tigerWs = new WebSocket('ws://127.0.0.1:21310');
                tigerWs.onopen = () => {
                    btn.className = 'chip-btn active';
                    btn.textContent = '🐯 ON';
                    if (manual) showToast('🐯 Подключено к Tiger.Trade');
                };
                tigerWs.onclose = () => {
                    btn.className = 'chip-btn';
                    btn.textContent = '🐯 Tiger';
                };
                tigerWs.onerror = () => {
                    btn.className = 'chip-btn';
                    btn.textContent = '🐯 Tiger';
                };
            } catch {}
        }

        function openInTiger(exchange, symbol) {
            if (!tigerWs || tigerWs.readyState !== 1) return;
            const grp = Number(document.getElementById('tiger-group').value || 1);
            const broker = document.getElementById('tiger-broker').checked;
            const exMap = {
                Binance: broker ? 'BINANCE_F' : 'BINANCEF',
                Bybit: 'BYBITF',
                OKX: 'OKXF',
                Bitget: 'BITGETF',
                Gate: 'GATEIOF',
                Aster: 'BINANCEF'
            };
            try {
                tigerWs.send(JSON.stringify({
                    action: 'SetTicker',
                    exchange: exMap[exchange] || 'BINANCEF',
                    ticker: symbol,
                    group: grp
                }));
                showToast(`🐯 Открыто: ${symbol} (${exchange})`);
            } catch {}
        }

        function openBanModal(symbol, ev) {
            if (ev) ev.stopPropagation();
            pendingBanCoin = baseCoin(symbol);
            document.getElementById('ban-modal-coin').textContent = pendingBanCoin;
            document.getElementById('ban-modal-bg').classList.add('open');
        }

        function closeBanModal() {
            document.getElementById('ban-modal-bg').classList.remove('open');
        }

        async function confirmBanModal(scope) {
            closeBanModal();
            if (!pendingBanCoin) return;
            await sendBanUpdate(pendingBanCoin, 'ban', scope);
        }

        async function addBannedFromInput() {
            const inp = document.getElementById('ban-input');
            const coin = baseCoin(inp.value);
            const scope = document.getElementById('ban-scope').value;
            if (!coin) return;
            inp.value = '';
            await sendBanUpdate(coin, 'ban', scope);
        }

        async function sendBanUpdate(coin, action, scope = 'ALL') {
            try {
                const res = await fetch('/api/ban', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ user_id: userId, coin, action, scope })
                });
                if (res.ok) {
                    const out = await res.json();
                    userBannedCoins = out.banned_coins || {};
                    renderBannedCoins();
                    showToast(action === 'ban' ? `🚫 ${coin} скрыта` : `✅ ${coin} возвращена`);
                    loadData();
                }
            } catch { showToast('Ошибка обновления списка'); }
        }

        function renderBannedCoins() {
            const box = document.getElementById('banned-list');
            const entries = Object.entries(userBannedCoins || {});
            if (!entries.length) {
                box.innerHTML = '<div class="meta">Список пуст</div>';
                return;
            }
            const lbl = { ALL: 'Все', UPTICK: 'Аптики', ROBOT: 'Роботы', DENSITY: 'Плотности' };
            box.innerHTML = entries.map(([c, sc]) =>
                `<span class="ban-tag">${c} <span style="opacity:.7">(${lbl[sc]||sc})</span>` +
                `<button onclick="sendBanUpdate('${c}','unban')">✕</button></span>`
            ).join('');
        }

        function renderUpticks() {
            const liveBox = document.getElementById('live-active-upticks');
            const act = cachedActiveUp.filter(x => upExFilter === 'ALL' || x.exchange === upExFilter);
            document.getElementById('live-up-cnt').textContent = act.length;
            liveBox.innerHTML = act.length ? act.map(a => {
                const isL = a.side === 'LONG';
                return `<div class="card ${isL?'long':'short'}" style="margin:0" onclick="openInTiger('${a.exchange}','${a.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${a.symbol}</span><span class="ex-tag">${a.exchange}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🧱 ${fmtUsd(a.wall_usd)}</span>
                            <span class="side-badge ${isL?'long':'short'}">${a.side}</span>
                            <button class="ban-x" onclick="openBanModal('${a.symbol}', event)">✕</button>
                        </div>
                    </div>
                </div>`;
            }).join('') : '<div class="empty">Сейчас активных аптиков нет</div>';

            const list = document.getElementById('upticks-list');
            const rows = cachedUpticks.filter(x => upExFilter === 'ALL' || x.exchange === upExFilter);
            list.innerHTML = rows.length ? rows.map(r => {
                const isL = r.side === 'LONG';
                return `<div class="card ${isL?'long':'short'}" onclick="openInTiger('${r.exchange}','${r.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${r.symbol}</span><span class="ex-tag">${r.exchange}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🧱 ${fmtUsd(r.wall_usd)}</span>
                            <span class="side-badge ${isL?'long':'short'}">${r.side}</span>
                            <button class="ban-x" onclick="openBanModal('${r.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta">
                        <span>Цена: <b>${r.price}</b> · Планка: <b>${r.limit_price}</b></span>
                        <span>24ч: <b>${fmtUsd(r.volume_24h_usd)}</b> · ${r.utc_time}</span>
                    </div>
                </div>`;
            }).join('') : '<div class="empty">За сегодня (UTC) аптиков пока не было</div>';
        }

        function renderRobots() {
            const liveBox = document.getElementById('live-active-robots');
            const act = cachedActiveRob.filter(x => robExFilter === 'ALL' || x.exchange === robExFilter);
            document.getElementById('live-rob-cnt').textContent = act.length;
            liveBox.innerHTML = act.length ? act.map(a => {
                const isB = a.side === 'BUY';
                return `<div class="card ${isB?'long':'short'}" style="margin:0" onclick="openInTiger('${a.exchange}','${a.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${a.symbol}</span><span class="ex-tag">${a.exchange}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">${fmtUsd(a.total_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${isB?'ПОКУПАШ':'ПРОДАВАШ'}</span>
                            <button class="ban-x" onclick="openBanModal('${a.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta"><span>Ударов: <b>${a.prints_count}</b> · раз в <b>${a.avg_interval_sec}с</b></span></div>
                </div>`;
            }).join('') : '<div class="empty">Сейчас активных роботов нет</div>';

            const list = document.getElementById('robots-list');
            const rows = cachedRobots.filter(x => robExFilter === 'ALL' || x.exchange === robExFilter);
            list.innerHTML = rows.length ? rows.map(r => {
                const isB = r.side === 'BUY';
                return `<div class="card ${isB?'long':'short'}" onclick="openInTiger('${r.exchange}','${r.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${r.symbol}</span><span class="ex-tag">${r.exchange}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">${fmtUsd(r.total_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${isB?'ПОКУПАШ':'ПРОДАВАШ'}</span>
                            <button class="ban-x" onclick="openBanModal('${r.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta">
                        <span><b>${r.prints_count}×</b> ~${fmtUsd(r.avg_print_usd)} / <b>${r.avg_interval_sec}с</b> (${r.dominance_pct}%)</span>
                        <span>24ч: <b>${fmtUsd(r.volume_24h_usd)}</b> · ${r.utc_time}</span>
                    </div>
                </div>`;
            }).join('') : '<div class="empty">За сегодня (UTC) сигналов Покупаш/Продаваш пока не было</div>';
        }

        function renderDensities() {
            const liveBox = document.getElementById('live-active-densities');
            const act = cachedActiveDen.filter(x => denExFilter === 'ALL' || x.exchange === denExFilter);
            document.getElementById('live-den-cnt').textContent = act.length;
            liveBox.innerHTML = act.length ? act.map(a => {
                const isB = a.side === 'BID';
                const mk = a.market || 'Futures';
                return `<div class="card ${isB?'long':'short'}" style="margin:0" onclick="openInTiger('${a.exchange}','${a.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${a.symbol}</span><span class="ex-tag">${a.exchange} ${mk}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🧱 ${fmtUsd(a.wall_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${a.side}</span>
                            <button class="ban-x" onclick="openBanModal('${a.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta"><span>Цена: <b>${a.wall_price}</b> · Осталось: <b>${a.dist_pct}%</b> · <b>${Math.round(a.age_sec)}с</b> · ×${a.ratio}</span></div>
                </div>`;
            }).join('') : '<div class="empty">Сейчас крупных плотностей нет</div>';

            const list = document.getElementById('densities-list');
            const rows = cachedDensities.filter(x => denExFilter === 'ALL' || x.exchange === denExFilter);
            list.innerHTML = rows.length ? rows.map(r => {
                const isB = r.side === 'BID';
                const mk = r.market || 'Futures';
                return `<div class="card ${isB?'long':'short'}" onclick="openInTiger('${r.exchange}','${r.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${r.symbol}</span><span class="ex-tag">${r.exchange} ${mk}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🧱 ${fmtUsd(r.wall_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${r.side}</span>
                            <button class="ban-x" onclick="openBanModal('${r.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta">
                        <span>Стенка: <b>${r.wall_price}</b> · Осталось: <b>${r.dist_pct}%</b> · ×${r.ratio}</span>
                        <span>24ч: <b>${fmtUsd(r.volume_24h_usd)}</b> · ${r.utc_time}</span>
                    </div>
                </div>`;
            }).join('') : '<div class="empty">За сегодня (UTC) плотностей пока не было</div>';
        }

        function renderZavals() {
            const liveBox = document.getElementById('live-active-zaval');
            if (!liveBox) return;
            const act = cachedActiveZav.filter(x => zavExFilter === 'ALL' || x.exchange === zavExFilter);
            document.getElementById('live-zav-cnt').textContent = act.length;
            liveBox.innerHTML = act.length ? act.map(a => {
                const isB = a.side === 'BID';
                const mk = a.market || 'Futures';
                return `<div class="card ${isB?'long':'short'}" style="margin:0" onclick="openInTiger('${a.exchange}','${a.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${a.symbol}</span><span class="ex-tag">${a.exchange} ${mk}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🏔 ${fmtUsd(a.total_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${isB?'BID → LONG':'ASK → SHORT'}</span>
                            <button class="ban-x" onclick="openBanModal('${a.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta"><span>Зона: <b>${a.min_dist_pct}%–${a.max_dist_pct}%</b> (${a.levels_count} шт) · Перекос: <b>×${a.imbalance}</b> · <b>${a.vol_share_pct}%</b> 24ч</span></div>
                </div>`;
            }).join('') : '<div class="empty">Сейчас активных завалов нет</div>';

            const list = document.getElementById('zaval-list');
            const rows = cachedZavals.filter(x => zavExFilter === 'ALL' || x.exchange === zavExFilter);
            list.innerHTML = rows.length ? rows.map(r => {
                const isB = r.side === 'BID';
                const mk = r.market || 'Futures';
                return `<div class="card ${isB?'long':'short'}" onclick="openInTiger('${r.exchange}','${r.symbol}')">
                    <div class="card-top">
                        <div class="sym-wrap"><span>${r.symbol}</span><span class="ex-tag">${r.exchange} ${mk}</span></div>
                        <div style="display:flex;gap:5px;align-items:center">
                            <span class="wall-badge">🏔 ${fmtUsd(r.total_usd)}</span>
                            <span class="side-badge ${isB?'long':'short'}">${isB?'BID → LONG':'ASK → SHORT'}</span>
                            <button class="ban-x" onclick="openBanModal('${r.symbol}', event)">✕</button>
                        </div>
                    </div>
                    <div class="card-meta">
                        <span>Зона: <b>${r.min_dist_pct}%–${r.max_dist_pct}%</b> (${r.levels_count} шт) · ×${r.imbalance} · ${r.vol_share_pct}% 24ч</span>
                        <span>24ч: <b>${fmtUsd(r.volume_24h_usd)}</b> · ${r.utc_time}</span>
                    </div>
                </div>`;
            }).join('') : '<div class="empty">За сегодня (UTC) завалов пока не было</div>';
        }

        async function saveGlobalSettings(fromQuickToggle = false) {
            enableUpticks = document.getElementById('set-en-upticks').checked;
            enableRobots = document.getElementById('set-en-robots').checked;
            enableDensities = document.getElementById('set-en-densities').checked;
            enableZaval = document.getElementById('set-en-zaval').checked;
            const uptickCfg = readUptickConfigFromUI();
            const robotCfg = readRobotConfigFromUI();
            const densityCfg = readDensityConfigFromUI();
            const zavalCfg = readZavalConfigFromUI();
            const discordCfg = readDiscordConfigFromUI();
            updateFeatureUI();
            updateRobotSummary();
            updateDensitySummary();
            updateZavalSummary();
            saveLocalPrefs();
            try {
                const res = await fetch('/api/settings', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        user_id: userId,
                        min_volume: Number(document.getElementById('set-vol').value || 100000),
                        min_robot_usd: robotCfg.min_total_usd,
                        enable_upticks: enableUpticks,
                        enable_robots: enableRobots,
                        enable_densities: enableDensities,
                        enable_zaval: enableZaval,
                        uptick_config: uptickCfg,
                        robot_config: robotCfg,
                        density_config: densityCfg,
                        zaval_config: zavalCfg,
                        discord_config: discordCfg
                    })
                });
                if (res.ok) {
                    const out = await res.json();
                    if (out.uptick_config) applyUptickConfigToUI(out.uptick_config);
                    if (out.robot_config) applyRobotConfigToUI(out.robot_config);
                    if (out.density_config) applyDensityConfigToUI(out.density_config);
                    if (out.zaval_config) applyZavalConfigToUI(out.zaval_config);
                    if (out.discord_config) applyDiscordConfigToUI(out.discord_config);
                    if (!fromQuickToggle) showToast('✅ Настройки сохранены и применены');
                    loadData();
                }
            } catch { showToast('Ошибка сохранения'); }
        }

        async function loadData() {
            try {
                const res = await fetch('/api/data?user_id=' + encodeURIComponent(userId));
                if (!res.ok) return;
                const data = await res.json();

                if (!settingsInitialized) {
                    document.getElementById('set-vol').value = data.user_min_volume || 100000;
                    if (data.user_uptick_config) {
                        applyUptickConfigToUI(data.user_uptick_config);
                    } else {
                        renderUptickExChecks();
                        renderUptickPerExInputs({});
                    }
                    if (data.user_robot_config) {
                        applyRobotConfigToUI(data.user_robot_config);
                    } else {
                        document.getElementById('set-robot-usd').value = data.user_min_robot_usd || 25000;
                    }
                    if (data.user_density_config) {
                        applyDensityConfigToUI(data.user_density_config);
                    } else {
                        renderDensityThresholdInputs(DEFAULT_DEN_THRESHOLDS);
                        renderDensityExChecks();
                    }
                    if (data.user_zaval_config) {
                        applyZavalConfigToUI(data.user_zaval_config);
                    } else {
                        renderZavalExChecks();
                        updateZavalSummary();
                    }
                    if (data.user_discord_config) {
                        applyDiscordConfigToUI(data.user_discord_config);
                    }
                    if (userId) {
                        enableUpticks = Boolean(data.user_enable_upticks);
                        enableRobots = Boolean(data.user_enable_robots);
                        enableDensities = data.user_enable_densities !== false;
                        enableZaval = data.user_enable_zaval !== false;
                        updateFeatureUI();
                    }
                    userBannedCoins = data.user_banned_coins || {};
                    renderBannedCoins();
                    settingsInitialized = true;
                }

                cachedActiveUp = data.active || [];
                cachedUpticks = data.history || [];
                cachedActiveRob = data.active_robots || [];
                cachedRobots = data.robots_history || [];
                cachedActiveDen = data.active_densities || [];
                cachedDensities = data.densities_history || [];
                cachedActiveZav = data.active_zavals || [];
                cachedZavals = data.zaval_history || [];

                if (cachedUpticks.length) {
                    const topUp = cachedUpticks[0];
                    if (firstLoadDone && topUp.id > lastUptickId && enableUpticks) {
                        if (document.getElementById('snd-uptick').checked) {
                            const sideRu = topUp.side === 'LONG' ? 'Лонг' : 'Шорт';
                            const exRu = EX_VOICE[topUp.exchange] || topUp.exchange;
                            speakText(`Аптик на бирже ${exRu}. ${baseCoin(topUp.symbol)}. ${sideRu}. Плотность ${fmtUsdVoice(topUp.wall_usd)}`);
                        }
                        if (document.getElementById('tiger-auto-up').checked) {
                            openInTiger(topUp.exchange, topUp.symbol);
                        }
                    }
                    lastUptickId = Math.max(lastUptickId, topUp.id);
                }

                if (cachedRobots.length) {
                    const topRob = cachedRobots[0];
                    if (firstLoadDone && topRob.id > lastRobotId && enableRobots) {
                        if (document.getElementById('snd-robot').checked) {
                            const who = topRob.side === 'BUY' ? 'Покупаш' : 'Продаваш';
                            const exRu = EX_VOICE[topRob.exchange] || topRob.exchange;
                            speakText(`${who} на бирже ${exRu}. ${baseCoin(topRob.symbol)}. ${fmtUsdVoice(topRob.total_usd)}`);
                        }
                        if (document.getElementById('tiger-auto-rob').checked) {
                            openInTiger(topRob.exchange, topRob.symbol);
                        }
                    }
                    lastRobotId = Math.max(lastRobotId, topRob.id);
                }

                if (cachedDensities.length) {
                    const topDen = cachedDensities[0];
                    if (firstLoadDone && topDen.id > lastDensityId && enableDensities) {
                        if (document.getElementById('snd-uptick').checked) {
                            const exRu = EX_VOICE[topDen.exchange] || topDen.exchange;
                            speakText(`Плотность на бирже ${exRu}. ${baseCoin(topDen.symbol)}. ${fmtUsdVoice(topDen.wall_usd)}`);
                        }
                    }
                    lastDensityId = Math.max(lastDensityId, topDen.id);
                }

                firstLoadDone = true;
                renderUpticks();
                renderRobots();
                renderDensities();
                renderZavals();
            } catch {}
        }

        let exchangeStoreData = null;

        async function loadExchangeSettings() {
            try {
                const res = await fetch('/api/exchanges');
                if (!res.ok) return;
                exchangeStoreData = await res.json();
                const sel = document.getElementById('ex-set-select');
                if (!sel) return;
                const prev = sel.value || 'Binance';
                const opts = (exchangeStoreData.exchanges || []).map(ex => {
                    const en = (exchangeStoreData.resolved && exchangeStoreData.resolved[ex] && exchangeStoreData.resolved[ex].exchange.enabled !== false);
                    return `<option value="${ex}">${en ? '🟢' : '🔴'} ${ex} — ${en ? 'ON' : 'OFF'}</option>`;
                });
                opts.push('<option value="GLOBAL">🌐 Global Settings (По умолчанию)</option>');
                sel.innerHTML = opts.join('');
                if ([...sel.options].some(o => o.value === prev)) sel.value = prev;
                renderSelectedExchangeUI();
            } catch {}
        }

        function renderSelectedExchangeUI() {
            if (!exchangeStoreData) return;
            const sel = document.getElementById('ex-set-select');
            if (!sel) return;
            const target = sel.value;
            const isGlobal = target === 'GLOBAL';
            document.getElementById('ex-set-status-row').style.display = isGlobal ? 'none' : 'flex';
            document.getElementById('ex-set-markets-box').style.display = isGlobal ? 'none' : 'block';
            const c = isGlobal ? exchangeStoreData.global_settings : (exchangeStoreData.resolved[target]?.exchange || exchangeStoreData.global_settings);
            const sp = isGlobal ? c : (exchangeStoreData.resolved[target]?.spot || c);
            const ft = isGlobal ? c : (exchangeStoreData.resolved[target]?.futures || c);
            document.getElementById('ex-set-enabled').checked = c.enabled !== false;
            document.getElementById('ex-set-spot-en').checked = sp.spot_enabled !== false;
            document.getElementById('ex-set-fut-en').checked = ft.futures_enabled !== false;
            document.getElementById('ex-set-spot-wall').value = sp.min_wall_usd ?? 300000;
            document.getElementById('ex-set-fut-wall').value = ft.min_wall_usd ?? 300000;
            document.getElementById('ex-set-conf').value = c.confirmation_time_sec ?? 300;
            document.getElementById('ex-set-dist').value = c.max_dist_pct ?? 10;
            document.getElementById('ex-set-score').value = c.min_density_score ?? 65;
            document.getElementById('ex-set-mode').value = c.mode || 'Balanced';
            document.getElementById('ex-set-volchg').value = c.max_volume_change_pct ?? 35;
            document.getElementById('ex-set-nscore').value = c.notify_min_score ?? 65;
            document.getElementById('ex-set-buy').checked = c.buy_enabled !== false;
            document.getElementById('ex-set-sell').checked = c.sell_enabled !== false;
            document.getElementById('ex-set-f-mov').checked = c.filter_moving_wall !== false;
            document.getElementById('ex-set-f-spf').checked = c.filter_spoof_behavior !== false;
            document.getElementById('ex-set-f-fls').checked = c.filter_flash_wall !== false;
            document.getElementById('ex-set-f-rea').checked = c.filter_reappearing_wall !== false;
            document.getElementById('ex-set-f-abs').checked = c.detect_absorption !== false;
            document.getElementById('ex-set-f-crs').checked = Boolean(c.cross_exchange_confirm);
            document.getElementById('ex-set-n-en').checked = c.notify_enabled !== false;
            document.getElementById('ex-set-n-obs').checked = Boolean(c.notify_observing);
            document.getElementById('ex-set-excl').value = (c.excluded_coins || []).join(', ');
        }

        async function applySelectedExchangeMode() {
            const target = document.getElementById('ex-set-select').value;
            const mode = document.getElementById('ex-set-mode').value;
            if (!target || target === 'GLOBAL') return;
            try {
                const res = await fetch('/api/exchanges', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ action: 'apply_mode', exchange_id: target, mode })
                });
                if (res.ok) {
                    showToast(`✅ Режим ${mode} применён для ${target}`);
                    await loadExchangeSettings();
                }
            } catch {}
        }

        async function saveSelectedExchange() {
            const target = document.getElementById('ex-set-select').value;
            const isGlobal = target === 'GLOBAL';
            const params = {
                confirmation_time_sec: Number(document.getElementById('ex-set-conf').value || 300),
                max_dist_pct: Number(document.getElementById('ex-set-dist').value || 10),
                min_density_score: Number(document.getElementById('ex-set-score').value || 65),
                mode: document.getElementById('ex-set-mode').value || 'Balanced',
                max_volume_change_pct: Number(document.getElementById('ex-set-volchg').value || 35),
                notify_min_score: Number(document.getElementById('ex-set-nscore').value || 65),
                buy_enabled: document.getElementById('ex-set-buy').checked,
                sell_enabled: document.getElementById('ex-set-sell').checked,
                filter_moving_wall: document.getElementById('ex-set-f-mov').checked,
                filter_spoof_behavior: document.getElementById('ex-set-f-spf').checked,
                filter_flash_wall: document.getElementById('ex-set-f-fls').checked,
                filter_reappearing_wall: document.getElementById('ex-set-f-rea').checked,
                detect_absorption: document.getElementById('ex-set-f-abs').checked,
                cross_exchange_confirm: document.getElementById('ex-set-f-crs').checked,
                notify_enabled: document.getElementById('ex-set-n-en').checked,
                notify_observing: document.getElementById('ex-set-n-obs').checked,
                notify_confirmed_only: !document.getElementById('ex-set-n-obs').checked,
                excluded_coins: document.getElementById('ex-set-excl').value || ''
            };
            const body = isGlobal
                ? { action: 'save_global', params }
                : {
                    action: 'save_exchange',
                    exchange_id: target,
                    params: { ...params, enabled: document.getElementById('ex-set-enabled').checked },
                    spot_params: {
                        spot_enabled: document.getElementById('ex-set-spot-en').checked,
                        min_wall_usd: Number(document.getElementById('ex-set-spot-wall').value || 300000)
                    },
                    futures_params: {
                        futures_enabled: document.getElementById('ex-set-fut-en').checked,
                        min_wall_usd: Number(document.getElementById('ex-set-fut-wall').value || 300000)
                    },
                    pair_symbol: (document.getElementById('ex-set-pair-sym').value || '').trim(),
                    pair_min_wall_usd: Number(document.getElementById('ex-set-pair-usd').value || 0)
                };
            try {
                const res = await fetch('/api/exchanges', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(body)
                });
                const out = await res.json();
                if (res.ok && out.ok) {
                    document.getElementById('ex-set-pair-sym').value = '';
                    document.getElementById('ex-set-pair-usd').value = '';
                    showToast(`💾 Настройки ${isGlobal ? 'Global' : target} сохранены`);
                    await loadExchangeSettings();
                } else {
                    showToast('❌ ' + (out.detail || 'Ошибка валидации'));
                }
            } catch { showToast('❌ Ошибка сохранения'); }
        }

        async function resetSelectedExchange() {
            const target = document.getElementById('ex-set-select').value;
            if (!target || target === 'GLOBAL') return;
            try {
                const res = await fetch('/api/exchanges', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ action: 'reset_exchange', exchange_id: target })
                });
                if (res.ok) {
                    showToast(`♻️ Настройки ${target} сброшены к Global`);
                    await loadExchangeSettings();
                }
            } catch {}
        }

        loadLocalPrefs();
        renderExFilters();
        connectTiger(false);
        loadData();
        loadExchangeSettings();
        // Мгновенный SSE-пуш (без 1-секундной задержки для озвучки и автооткрытия Tiger.Trade)
        (function connectSSE() {
            try {
                const es = new EventSource('/api/events');
                es.onmessage = () => loadData();
                es.onerror = () => {
                    try { es.close(); } catch {}
                    setTimeout(connectSSE, 3000);
                };
            } catch {}
        })();
        setInterval(loadData, 5000);
    </script>
</body>
</html>
"""


# ==================== FASTAPI СЕРВЕР ====================

class SettingsPayload(BaseModel):
    user_id: int
    min_volume: float = DEFAULT_MIN_VOLUME
    min_robot_usd: float = DEFAULT_MIN_ROBOT_USD
    enable_upticks: bool = True
    enable_robots: bool = True
    enable_densities: bool = True
    enable_zaval: bool = True
    uptick_config: Optional[Dict[str, Any]] = None
    robot_config: Optional[Dict[str, Any]] = None
    density_config: Optional[Dict[str, Any]] = None
    zaval_config: Optional[Dict[str, Any]] = None
    discord_config: Optional[Dict[str, Any]] = None


class DiscordTestPayload(BaseModel):
    user_id: int = 0
    discord_config: Optional[Dict[str, Any]] = None


class BanPayload(BaseModel):
    user_id: int
    coin: str
    action: str = "ban"  # ban | unban


class ExchangeSettingsPayload(BaseModel):
    action: str = "save_exchange"
    exchange_id: str = ""
    mode: str = ""
    params: Optional[Dict[str, Any]] = None
    spot_params: Optional[Dict[str, Any]] = None
    futures_params: Optional[Dict[str, Any]] = None
    pair_symbol: str = ""
    pair_min_wall_usd: float = 0.0
    scope: str = "ALL"   # ALL | UPTICK | ROBOT


async def _run_telegram_polling() -> None:
    if bot is None:
        logger.warning("BOT_TOKEN не задан — Telegram-бот не запущен.")
        return
    while True:
        try:
            await bot.delete_webhook(drop_pending_updates=True)
            await dp.start_polling(bot, handle_signals=False)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Ошибка polling Telegram (%s) — перезапуск через 5с", exc)
            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _http_session
    await init_db()
    await load_engine_robot_config()
    await load_engine_density_config()
    await load_engine_zaval_config()
    await get_cached_users(force=True)

    ws_session = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(
            limit=80,
            ttl_dns_cache=300,
            keepalive_timeout=30,
            enable_cleanup_closed=True,
        ),
        headers={"User-Agent": "Mozilla/5.0"},
    )
    # Отдельная HTTP-сессия для плотностей: умеренный пул на Railway, чтобы экономить CPU/RAM/трафик
    _is_cloud = bool(os.getenv("RAILWAY_ENVIRONMENT") or os.getenv("RAILWAY_PUBLIC_DOMAIN"))
    density_session = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(
            limit=32 if _is_cloud else 24,
            limit_per_host=6 if _is_cloud else 8,
            ttl_dns_cache=300,
            keepalive_timeout=20,
            enable_cleanup_closed=True,
        ),
        headers={"User-Agent": "Mozilla/5.0"},
    )
    _http_session = ws_session
    # Сразу загружаем со всех 6 бирж актуальные списки акций/ETF/металлов/нефти до запуска роботов
    await refresh_tradfi_metadata(ws_session)

    tasks: List[asyncio.Task[Any]] = [
        asyncio.create_task(_run_telegram_polling()),
        asyncio.create_task(notify_bot_updated()),
        *create_uptick_tasks(ws_session, engine),
        *create_robot_tasks(ws_session, robot_engine),
        *create_density_tasks(density_session, density_engine),
    ]

    logger.info(
        "Запущены модули: upticks.py (7 WS), robots.py (11 WS Spot/Futures, shadow=%s), densities.py (7 бирж) и discord_notifier.py.",
        "ON" if robot_engine.shadow_mode else "OFF",
    )
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        _http_session = None
        await ws_session.close()
        await density_session.close()
        await close_discord_session()
        if bot is not None:
            await bot.session.close()
        if _pg_pool is not None:
            await _pg_pool.close()


app = FastAPI(lifespan=lifespan)


@app.api_route("/", methods=["GET", "HEAD"])
async def root_status() -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "uptick-robot-screener"})


@app.api_route("/ping", methods=["GET", "HEAD"])
async def ping() -> JSONResponse:
    return JSONResponse(
        {
            "status": "ok",
            "uptick_exchanges": 7,
            "robot_exchanges": 8,
            "robot_feeds": 12,
            "robot_shadow_mode": robot_engine.shadow_mode,
        }
    )


@app.get("/api/events")
async def api_events() -> StreamingResponse:
    async def _gen():
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=32)
        _sse_subscribers.append(q)
        try:
            yield ": connected\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=25.0)
                    yield msg
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            if q in _sse_subscribers:
                _sse_subscribers.remove(q)

    return StreamingResponse(
        _gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/ping")
async def ping() -> JSONResponse:
    return JSONResponse({"status": "ok"})


@app.get("/", response_class=HTMLResponse)
async def root_webapp() -> HTMLResponse:
    return HTMLResponse(WEBAPP_HTML)


@app.get("/webapp", response_class=HTMLResponse)
async def webapp() -> HTMLResponse:
    return HTMLResponse(WEBAPP_HTML)


@app.get("/api/data")
async def api_data(user_id: int = Query(default=0)) -> JSONResponse:
    await refresh_api_cache()
    today_utc = _api_cache["utc_date"]

    user_min_vol = DEFAULT_MIN_VOLUME
    user_min_robot = DEFAULT_MIN_ROBOT_USD
    user_en_upticks = True
    user_en_robots = True
    user_en_densities = True
    user_en_zaval = True
    user_banned_map: Dict[str, str] = {}
    user_uptick_cfg: Dict[str, Any] = normalize_uptick_config(None)
    user_robot_cfg: Dict[str, Any] = dict(robot_engine.config)
    user_density_cfg: Dict[str, Any] = dict(density_engine.config)
    user_zaval_cfg: Dict[str, Any] = dict(zaval_engine.config)
    user_discord_cfg: Dict[str, Any] = normalize_discord_config(None)

    if user_id:
        row = await db_fetchone(
            "SELECT min_volume, min_robot_usd, uptick_config, robot_config, density_config, zaval_config, enable_upticks, enable_robots, enable_densities, enable_zaval, banned_coins, discord_config "
            "FROM users WHERE user_id = ?",
            (user_id,),
        )
        if row:
            user_min_vol = float(row.get("min_volume") or DEFAULT_MIN_VOLUME)
            user_min_robot = float(row.get("min_robot_usd") or DEFAULT_MIN_ROBOT_USD)
            user_en_upticks = int(row.get("enable_upticks") if row.get("enable_upticks") is not None else 1) == 1
            user_en_robots = int(row.get("enable_robots") if row.get("enable_robots") is not None else 1) == 1
            user_en_densities = int(row.get("enable_densities") if row.get("enable_densities") is not None else 1) == 1
            user_en_zaval = int(row.get("enable_zaval") if row.get("enable_zaval") is not None else 1) == 1
            user_banned_map = parse_banned_coins(row.get("banned_coins"))
            user_uptick_cfg = normalize_uptick_config(row.get("uptick_config"), fallback_min_vol=user_min_vol)
            user_robot_cfg = normalize_robot_config(row.get("robot_config"), fallback_min_total=user_min_robot)
            user_density_cfg = normalize_density_config(row.get("density_config"))
            user_zaval_cfg = normalize_zaval_config(row.get("zaval_config"))
            user_min_robot = float(user_robot_cfg["min_total_usd"])
            user_discord_cfg = normalize_discord_config(row.get("discord_config"))

    history_rows = [
        h
        for h in _api_cache["history"]
        if not is_blacklisted_symbol(str(h.get("symbol") or ""))
        and not is_coin_banned(extract_base_asset(str(h.get("symbol") or "")), user_banned_map, "UPTICK")
        and uptick_matches_user_config(
            str(h.get("exchange") or ""),
            str(h.get("side") or ""),
            float(h.get("wall_usd") or 0),
            float(h.get("volume_24h_usd") or 0),
            user_uptick_cfg,
        )
    ]

    active_upticks = [
        {"exchange": ex, "symbol": sym, "side": side.value, "wall_usd": wall}
        for ex, sym, side, vol, wall in engine.get_active_upticks()
        if not is_blacklisted_symbol(sym)
        and not is_coin_banned(extract_base_asset(sym), user_banned_map, "UPTICK")
        and uptick_matches_user_config(ex, side.value, wall, vol, user_uptick_cfg)
    ]

    robots_rows = [
        r
        for r in _api_cache["robots"]
        if not is_robot_blacklisted_symbol(str(r.get("symbol") or ""), str(r.get("exchange") or ""))
        and not is_coin_banned(extract_base_asset(str(r.get("symbol") or "")), user_banned_map, "ROBOT")
        and robot_matches_user_config(
            str(r.get("exchange") or ""),
            str(r.get("side") or ""),
            float(r.get("total_usd") or 0),
            int(r.get("prints_count") or 0),
            float(r.get("avg_print_usd") or 0),
            float(r.get("avg_interval_sec") or 0),
            float(r.get("dominance_pct") or 0),
            float(r.get("volume_24h_usd") or 0),
            user_robot_cfg,
        )
    ]

    active_robots = [
        {
            "exchange": ex,
            "symbol": sym,
            "side": side.value,
            "total_usd": usd,
            "prints_count": cnt,
            "avg_interval_sec": round(avg_int, 2),
        }
        for ex, sym, side, usd, cnt, avg_int, avg_pr, dom, vol in robot_engine.get_active_robots()
        if not is_robot_blacklisted_symbol(sym, ex)
        and not is_coin_banned(extract_base_asset(sym), user_banned_map, "ROBOT")
        and robot_matches_user_config(ex, side.value, usd, cnt, avg_pr, avg_int, dom, vol, user_robot_cfg)
    ]

    densities_rows = [
        d
        for d in _api_cache.get("densities", [])
        if not is_coin_banned(extract_base_asset(str(d.get("symbol") or "")), user_banned_map, "DENSITY")
        and density_matches_user_config(
            str(d.get("exchange") or ""),
            str(d.get("side") or ""),
            float(d.get("wall_usd") or 0),
            float(d.get("dist_pct") or 0),
            float(d.get("age_sec") or 0),
            float(d.get("ratio") or 0),
            float(d.get("volume_24h_usd") or 0),
            user_density_cfg,
            market=str(d.get("market") or "Futures"),
            symbol=str(d.get("symbol") or ""),
        )
    ]

    active_densities = [
        {
            "exchange": ex,
            "market": mk,
            "symbol": sym,
            "side": side.value,
            "wall_price": w_px,
            "current_price": cur_px,
            "dist_pct": d_pct,
            "wall_usd": w_usd,
            "ratio": rat,
            "age_sec": age_s,
            "volume_24h_usd": vol,
        }
        for ex, mk, sym, side, w_px, cur_px, d_pct, w_usd, rat, age_s, vol in density_engine.get_active_densities()
        if not is_coin_banned(extract_base_asset(sym), user_banned_map, "DENSITY")
        and density_matches_user_config(ex, side.value, w_usd, d_pct, age_s, rat, vol, user_density_cfg, market=mk, symbol=sym)
    ]

    active_zavals = [
        {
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
            "utc_time": ev.timestamp_utc,
        }
        for ev in zaval_engine.get_active_zavals()
        if not is_coin_banned(extract_base_asset(ev.symbol), user_banned_map, "DENSITY")
        and zaval_matches_user_config(
            ev.side.value, ev.total_usd, ev.imbalance, ev.vol_share_pct, ev.levels_count, ev.age_sec, user_zaval_cfg, exchange=ev.exchange
        )
    ]

    zaval_rows = [
        z
        for z in zaval_engine.get_history()
        if not is_coin_banned(extract_base_asset(str(z.get("symbol") or "")), user_banned_map, "DENSITY")
        and zaval_matches_user_config(
            str(z.get("side") or ""),
            float(z.get("total_usd") or 0),
            float(z.get("imbalance") or 0),
            float(z.get("vol_share_pct") or 0),
            int(z.get("levels_count") or 0),
            float(z.get("age_sec") or 0),
            user_zaval_cfg,
            exchange=str(z.get("exchange") or ""),
        )
    ]

    return JSONResponse(
        {
            "utc_date": today_utc,
            "active": active_upticks,
            "history": history_rows,
            "active_robots": active_robots,
            "robots_history": robots_rows,
            "active_densities": active_densities,
            "densities_history": densities_rows,
            "active_zavals": active_zavals,
            "zaval_history": zaval_rows,
            "user_min_volume": user_min_vol,
            "user_min_robot_usd": user_min_robot,
            "user_uptick_config": user_uptick_cfg,
            "user_robot_config": user_robot_cfg,
            "user_density_config": user_density_cfg,
            "user_zaval_config": user_zaval_cfg,
            "user_discord_config": user_discord_cfg,
            "user_enable_upticks": user_en_upticks,
            "user_enable_robots": user_en_robots,
            "user_enable_densities": user_en_densities,
            "user_enable_zaval": user_en_zaval,
            "user_banned_coins": user_banned_map,
        }
    )


@app.post("/api/settings")
async def api_settings(payload: SettingsPayload) -> JSONResponse:
    vol = max(0.0, payload.min_volume)
    ucfg = normalize_uptick_config(payload.uptick_config, fallback_min_vol=vol) if isinstance(payload.uptick_config, dict) else normalize_uptick_config(None, fallback_min_vol=vol)
    rcfg_in = dict(payload.robot_config) if isinstance(payload.robot_config, dict) else {}
    if "min_total_usd" not in rcfg_in:
        rcfg_in["min_total_usd"] = payload.min_robot_usd
    rcfg = normalize_robot_config(rcfg_in, fallback_min_total=payload.min_robot_usd)
    rob_usd = float(rcfg["min_total_usd"])
    den_cfg = normalize_density_config(payload.density_config) if isinstance(payload.density_config, dict) else dict(density_engine.config)
    zav_cfg = normalize_zaval_config(payload.zaval_config) if isinstance(payload.zaval_config, dict) else dict(zaval_engine.config)
    en_up = 1 if payload.enable_upticks else 0
    en_rob = 1 if payload.enable_robots else 0
    en_den = 1 if payload.enable_densities else 0
    en_zav = 1 if payload.enable_zaval else 0

    dcfg: Optional[Dict[str, Any]] = None
    if isinstance(payload.discord_config, dict):
        dcfg = normalize_discord_config(payload.discord_config)

    if payload.user_id > 0:
        if dcfg is not None:
            await db_execute(
                "INSERT INTO users (user_id, min_volume, min_robot_usd, uptick_config, robot_config, density_config, zaval_config, enable_upticks, enable_robots, enable_densities, enable_zaval, discord_config) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET "
                "min_volume = excluded.min_volume, "
                "min_robot_usd = excluded.min_robot_usd, "
                "uptick_config = excluded.uptick_config, "
                "robot_config = excluded.robot_config, "
                "density_config = excluded.density_config, "
                "zaval_config = excluded.zaval_config, "
                "enable_upticks = excluded.enable_upticks, "
                "enable_robots = excluded.enable_robots, "
                "enable_densities = excluded.enable_densities, "
                "enable_zaval = excluded.enable_zaval, "
                "discord_config = excluded.discord_config",
                (payload.user_id, vol, rob_usd, json.dumps(ucfg), json.dumps(rcfg), json.dumps(den_cfg), json.dumps(zav_cfg), en_up, en_rob, en_den, en_zav, json.dumps(dcfg)),
            )
        else:
            await db_execute(
                "INSERT INTO users (user_id, min_volume, min_robot_usd, uptick_config, robot_config, density_config, zaval_config, enable_upticks, enable_robots, enable_densities, enable_zaval) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET "
                "min_volume = excluded.min_volume, "
                "min_robot_usd = excluded.min_robot_usd, "
                "uptick_config = excluded.uptick_config, "
                "robot_config = excluded.robot_config, "
                "density_config = excluded.density_config, "
                "zaval_config = excluded.zaval_config, "
                "enable_upticks = excluded.enable_upticks, "
                "enable_robots = excluded.enable_robots, "
                "enable_densities = excluded.enable_densities, "
                "enable_zaval = excluded.enable_zaval",
                (payload.user_id, vol, rob_usd, json.dumps(ucfg), json.dumps(rcfg), json.dumps(den_cfg), json.dumps(zav_cfg), en_up, en_rob, en_den, en_zav),
            )
    engine.update_config(ucfg)
    robot_engine.update_config(rcfg)
    density_engine.update_config(den_cfg)
    zaval_engine.update_config(zav_cfg, enabled=bool(en_zav))
    invalidate_users_cache()
    return JSONResponse({"status": "ok", "uptick_config": ucfg, "robot_config": rcfg, "density_config": den_cfg, "zaval_config": zav_cfg, "discord_config": dcfg})


@app.post("/api/discord/test")
async def api_discord_test(payload: DiscordTestPayload) -> JSONResponse:
    dcfg = normalize_discord_config(payload.discord_config)
    up_url = resolve_webhook_url(dcfg, "UPTICK")
    rob_url = resolve_webhook_url(dcfg, "ROBOT")
    den_url = resolve_webhook_url(dcfg, "DENSITY")
    zav_url = resolve_webhook_url(dcfg, "ZAVAL")
    targets: List[Tuple[str, str]] = []
    seen_urls: set = set()
    if up_url:
        lbl = "Аптики" if (rob_url and rob_url != up_url) or (den_url and den_url != up_url) or (zav_url and zav_url != up_url) else "Общий канал"
        targets.append((up_url, lbl))
        seen_urls.add(up_url)
    if rob_url and rob_url not in seen_urls:
        targets.append((rob_url, "Покупаш / Продаваш"))
        seen_urls.add(rob_url)
    if den_url and den_url not in seen_urls:
        targets.append((den_url, "Плотности"))
        seen_urls.add(den_url)
    if zav_url and zav_url not in seen_urls:
        targets.append((zav_url, "Завал стакана"))
        seen_urls.add(zav_url)
    if not targets:
        return JSONResponse(
            {"ok": False, "detail": "Укажите корректный Discord Webhook URL (или переменную в Render)"},
            status_code=400,
        )

    all_ok = True
    last_err = ""
    for url, lbl in targets:
        ok, err = await send_test_discord(url, label=lbl, session=_http_session)
        if not ok:
            all_ok = False
            last_err = err
    return JSONResponse({"ok": all_ok, "detail": "OK" if all_ok else last_err})


@app.post("/api/ban")
async def api_ban(payload: BanPayload) -> JSONResponse:
    base = extract_base_asset(payload.coin)
    if not base:
        return JSONResponse({"status": "error", "detail": "invalid coin"}, status_code=400)
    bmap: Dict[str, str] = {}
    if payload.user_id > 0:
        row = await db_fetchone("SELECT banned_coins FROM users WHERE user_id = ?", (payload.user_id,))
        bmap = parse_banned_coins(row.get("banned_coins") if row else None)
        if payload.action == "unban":
            bmap.pop(base, None)
        else:
            scope = payload.scope.upper() if payload.scope.upper() in ("ALL", "UPTICK", "ROBOT", "DENSITY") else "ALL"
            bmap[base] = scope
        await db_execute(
            "INSERT INTO users (user_id, banned_coins) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET banned_coins = excluded.banned_coins",
            (payload.user_id, json.dumps(bmap)),
        )
        invalidate_users_cache()
    return JSONResponse({"status": "ok", "banned_coins": bmap})


@app.get("/api/exchanges")
async def api_get_exchanges() -> JSONResponse:
    store = density_engine.settings_store
    exchanges = store.get_exchanges()
    resolved = {
        ex: {
            "exchange": store.resolve(ex),
            "spot": store.resolve(ex, "Spot"),
            "futures": store.resolve(ex, "Futures"),
        }
        for ex in exchanges
    }
    return JSONResponse(
        {
            "exchanges": exchanges,
            "global_settings": store.global_settings,
            "resolved": resolved,
        }
    )


@app.post("/api/exchanges")
async def api_post_exchanges(payload: ExchangeSettingsPayload) -> JSONResponse:
    store = density_engine.settings_store
    act = (payload.action or "").strip().lower()
    ex = (payload.exchange_id or "").strip()

    if act == "reset_exchange" and ex:
        store.reset_exchange(ex)
        await persist_exchange_density_settings()
        return JSONResponse({"ok": True})

    if act == "apply_mode" and ex:
        ok, msg = store.apply_mode_preset(ex, payload.mode)
        if not ok:
            return JSONResponse({"ok": False, "detail": msg}, status_code=400)
        await persist_exchange_density_settings()
        return JSONResponse({"ok": True, "detail": msg})

    if act == "save_global":
        for k, v in (payload.params or {}).items():
            ok, err = store.set_global(k, v)
            if not ok:
                return JSONResponse({"ok": False, "detail": err}, status_code=400)
        await persist_exchange_density_settings()
        return JSONResponse({"ok": True})

    if act == "save_exchange" and ex:
        for k, v in (payload.params or {}).items():
            ok, err = store.set_exchange(ex, k, v)
            if not ok:
                return JSONResponse({"ok": False, "detail": err}, status_code=400)
        for k, v in (payload.spot_params or {}).items():
            ok, err = store.set_market(ex, "Spot", k, v)
            if not ok:
                return JSONResponse({"ok": False, "detail": err}, status_code=400)
        for k, v in (payload.futures_params or {}).items():
            ok, err = store.set_market(ex, "Futures", k, v)
            if not ok:
                return JSONResponse({"ok": False, "detail": err}, status_code=400)
        if payload.pair_symbol and payload.pair_min_wall_usd > 0:
            ok, err = store.set_pair(ex, "Futures", payload.pair_symbol, "min_wall_usd", payload.pair_min_wall_usd)
            if not ok:
                return JSONResponse({"ok": False, "detail": err}, status_code=400)
        await persist_exchange_density_settings()
        return JSONResponse({"ok": True})

    return JSONResponse({"ok": False, "detail": "Неизвестное действие"}, status_code=400)


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
