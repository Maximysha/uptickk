"""
Независимый модуль отправки алертов в Discord через Webhooks (aiohttp).
Не требует установки discord.py и отдельного Discord-бота.

Поддерживает:
- Отдельные каналы для Аптиков и Покупаш/Продаваш, либо один общий канал.
- Настройку через переменные окружения Render:
    DISCORD_WEBHOOK_URL         — общий канал
    DISCORD_UPTICK_WEBHOOK_URL  — отдельный канал только для Аптиков
    DISCORD_ROBOT_WEBHOOK_URL   — отдельный канал только для Покупаш / Продаваш
- Настройку прямо из Mini App (сохраняется в БД).
"""

import asyncio
import json
import logging
import os
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from densities import DensityEvent, DensitySide, ZavalEvent, format_duration_ru
from robots import RobotEvent, RobotSide
from upticks import UptickEvent, UptickSide

logger = logging.getLogger("uptick_bot.discord")

# Цвета Discord Embed
COLOR_GREEN = 0x16C784
COLOR_RED = 0xEA3943
COLOR_BLUE = 0x3B82F6

VALID_WEBHOOK_PREFIXES = (
    "https://discord.com/api/webhooks/",
    "https://discordapp.com/api/webhooks/",
    "https://canary.discord.com/api/webhooks/",
    "https://ptb.discord.com/api/webhooks/",
)

DEFAULT_DISCORD_CONFIG: Dict[str, Any] = {
    "enabled": True,
    "send_upticks": True,
    "send_robots": True,
    "send_densities": True,
    "send_zaval": True,
    "uptick_webhook": "",
    "robot_webhook": "",
    "density_webhook": "",
    "zaval_webhook": "",
}


def is_valid_discord_webhook(url: str) -> bool:
    """Проверяет, что строка является корректным URL Discord Webhook."""
    clean = (url or "").strip()
    return bool(clean) and clean.startswith(VALID_WEBHOOK_PREFIXES) and len(clean) > 45


def get_env_webhooks() -> Tuple[str, str]:
    """Возвращает (uptick_webhook, robot_webhook) из переменных окружения."""
    common = (os.getenv("DISCORD_WEBHOOK_URL") or "").strip()
    up_env = (os.getenv("DISCORD_UPTICK_WEBHOOK_URL") or "").strip() or common
    rob_env = (os.getenv("DISCORD_ROBOT_WEBHOOK_URL") or "").strip() or common
    return (
        up_env if is_valid_discord_webhook(up_env) else "",
        rob_env if is_valid_discord_webhook(rob_env) else "",
    )


def get_env_density_webhook() -> str:
    """Возвращает отдельный Discord Webhook для плотностей (или общий DISCORD_WEBHOOK_URL)."""
    common = (os.getenv("DISCORD_WEBHOOK_URL") or "").strip()
    den_env = (os.getenv("DISCORD_DENSITY_WEBHOOK_URL") or "").strip() or common
    return den_env if is_valid_discord_webhook(den_env) else ""


def get_env_zaval_webhook() -> str:
    """Возвращает Discord Webhook для Завалов (DISCORD_ZAVAL_WEBHOOK_URL -> DISCORD_DENSITY_WEBHOOK_URL -> DISCORD_WEBHOOK_URL)."""
    common = (os.getenv("DISCORD_WEBHOOK_URL") or "").strip()
    den_env = (os.getenv("DISCORD_DENSITY_WEBHOOK_URL") or "").strip()
    zav_env = (os.getenv("DISCORD_ZAVAL_WEBHOOK_URL") or "").strip() or den_env or common
    return zav_env if is_valid_discord_webhook(zav_env) else ""


def normalize_discord_config(raw: Any) -> Dict[str, Any]:
    """Нормализует пользовательские настройки Discord из БД или запроса Mini App."""
    cfg = dict(DEFAULT_DISCORD_CONFIG)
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

    cfg["enabled"] = bool(data.get("enabled", cfg["enabled"]))
    cfg["send_upticks"] = bool(data.get("send_upticks", cfg["send_upticks"]))
    cfg["send_robots"] = bool(data.get("send_robots", cfg["send_robots"]))
    cfg["send_densities"] = bool(data.get("send_densities", cfg["send_densities"]))
    cfg["send_zaval"] = bool(data.get("send_zaval", cfg["send_zaval"]))

    up_url = str(data.get("uptick_webhook") or "").strip()
    rob_url = str(data.get("robot_webhook") or "").strip()
    den_url = str(data.get("density_webhook") or "").strip()
    zav_url = str(data.get("zaval_webhook") or "").strip()
    cfg["uptick_webhook"] = up_url if is_valid_discord_webhook(up_url) else ""
    cfg["robot_webhook"] = rob_url if is_valid_discord_webhook(rob_url) else ""
    cfg["density_webhook"] = den_url if is_valid_discord_webhook(den_url) else ""
    cfg["zaval_webhook"] = zav_url if is_valid_discord_webhook(zav_url) else ""
    return cfg


def resolve_webhook_url(cfg: Dict[str, Any], kind: str) -> str:
    """
    Определяет итоговый Discord Webhook URL для типа сигнала ('UPTICK', 'ROBOT', 'DENSITY' или 'ZAVAL').
    Приоритет:
    1) Заданный пользователем URL в Mini App (если заполнен только верхний — он работает как общий).
    2) Переменные окружения / .env.
    """
    if not cfg.get("enabled", True):
        return ""
    env_up, env_rob = get_env_webhooks()
    env_den = get_env_density_webhook()
    env_zav = get_env_zaval_webhook()

    user_up = str(cfg.get("uptick_webhook") or "").strip()
    user_rob = str(cfg.get("robot_webhook") or "").strip()
    user_den = str(cfg.get("density_webhook") or "").strip()
    user_zav = str(cfg.get("zaval_webhook") or "").strip()

    if kind == "UPTICK":
        if not cfg.get("send_upticks", True):
            return ""
        cand = user_up or env_up
        return cand if is_valid_discord_webhook(cand) else ""

    if kind == "ROBOT":
        if not cfg.get("send_robots", True):
            return ""
        # Если поле для роботов пустое, но указан верхний вебхук — используем его как общий канал
        cand = user_rob or user_up or env_rob
        return cand if is_valid_discord_webhook(cand) else ""

    if kind == "DENSITY":
        if not cfg.get("send_densities", True):
            return ""
        cand = user_den or user_up or env_den
        return cand if is_valid_discord_webhook(cand) else ""

    if kind == "ZAVAL":
        if not cfg.get("send_zaval", True):
            return ""
        cand = user_zav or user_den or user_up or env_zav
        return cand if is_valid_discord_webhook(cand) else ""

    return ""


_discord_session: Optional[aiohttp.ClientSession] = None


async def _get_discord_session() -> aiohttp.ClientSession:
    """Возвращает выделенную HTTP-сессию только для Discord (не зависит от 11 биржевых WebSocket)."""
    global _discord_session
    if _discord_session is None or _discord_session.closed:
        connector = aiohttp.TCPConnector(
            limit=16,
            ttl_dns_cache=300,
            keepalive_timeout=25,
            enable_cleanup_closed=True,
        )
        _discord_session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=6.0, sock_connect=3.0, sock_read=5.0),
        )
    return _discord_session


async def close_discord_session() -> None:
    global _discord_session
    if _discord_session is not None and not _discord_session.closed:
        await _discord_session.close()
    _discord_session = None


async def _post_discord_webhook(
    webhook_url: str,
    payload: Dict[str, Any],
    session: Optional[aiohttp.ClientSession] = None,
) -> Tuple[bool, str]:
    """
    Отправляет JSON-payload в Discord Webhook через выделенную сессию:
    - Не ждёт биржевые соединения (минимальная задержка).
    - Автоматически переподключается и повторяет отправку (до 3 попыток) при обрыве Wi-Fi /
      зависшем keep-alive сокете / таймауте / 429 Rate Limit.
    """
    if not is_valid_discord_webhook(webhook_url):
        return False, "Некорректный URL Discord Webhook"

    last_err = "Unknown error"
    for attempt in range(3):
        # На повторе после сетевого сбоя принудительно пересоздаём сессию (убирает «мёртвый» сокет на Android Wi-Fi)
        if attempt > 0:
            await close_discord_session()
        client = await _get_discord_session()
        try:
            async with client.post(
                webhook_url,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=6.0, sock_connect=3.0, sock_read=5.0),
            ) as resp:
                if resp.status in (200, 204):
                    return True, "OK"
                if resp.status == 429:
                    try:
                        body = await resp.json()
                        retry_after = min(4.0, float(body.get("retry_after") or 1.0))
                    except Exception:
                        retry_after = 1.0
                    last_err = f"HTTP 429 (retry {retry_after}s)"
                    await asyncio.sleep(retry_after)
                    continue
                if resp.status >= 500:
                    last_err = f"HTTP {resp.status}"
                    await asyncio.sleep(0.4 * (attempt + 1))
                    continue
                err_txt = (await resp.text())[:200]
                logger.warning("[Discord] HTTP %s: %s", resp.status, err_txt)
                return False, f"HTTP {resp.status}"
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
            last_err = str(exc) or exc.__class__.__name__
            logger.warning("[Discord] Сетевой сбой (попытка %s/3): %s", attempt + 1, last_err)
            await asyncio.sleep(0.35 * (attempt + 1))
        except Exception as exc:
            logger.warning("[Discord] Ошибка отправки: %s", exc)
            return False, str(exc)

    logger.warning("[Discord] Не удалось доставить после 3 попыток: %s", last_err)
    return False, last_err


async def send_uptick_discord(
    webhook_url: str,
    event: UptickEvent,
    session: Optional[aiohttp.ClientSession] = None,
) -> bool:
    """Отправляет минималистичную карточку (Embed) Аптика в Discord-канал: монета, биржа, LONG/SHORT, цена и время."""
    is_long = event.side == UptickSide.LONG
    side_emoji = "🟢" if is_long else "🔴"
    wall_qty = (event.wall_usd / event.price) if event.price > 0 else 0.0
    if wall_qty >= 1_000_000:
        qty_str = f"{wall_qty / 1_000_000:.2f}M монет"
    elif wall_qty >= 1_000:
        qty_str = f"{wall_qty / 1_000:.1f}K монет"
    else:
        qty_str = f"{wall_qty:,.0f} монет"
    step_cnt = int(getattr(event, "step_count", 1) or 1)
    title_prefix = f"🪜 ПЕРЕСТАВЛЯЕТ ПЛАНКУ (ШАГ #{step_cnt}) | " if step_cnt >= 2 else "🚨 ЕБАТЬ АПТИК | "
    mark_dev_pct = ((event.price - event.mark_price) / event.mark_price * 100.0) if event.mark_price > 0 else 0.0
    price_val = f"`{event.price:g}` (**{mark_dev_pct:+.2f}%** к mark)" if event.mark_price > 0 else f"`{event.price:g}`"
    payload = {
        "username": "Uptick Screener",
        "embeds": [
            {
                "title": f"{title_prefix}{side_emoji} {event.symbol} ({event.exchange})",
                "color": COLOR_GREEN if is_long else COLOR_RED,
                "fields": [
                    {"name": "Биржа", "value": f"**{event.exchange}**", "inline": True},
                    {"name": "Направление", "value": f"{side_emoji} **{event.side.value}**", "inline": True},
                    {"name": "Цена / Отрыв", "value": price_val, "inline": True},
                    {"name": "Плотность (вставляет)", "value": f"🧱 **${event.wall_usd:,.0f}** ({qty_str})", "inline": True},
                    {"name": "Спред / Сегодня", "value": f"**{event.spread_pct:g}%** · **{event.daily_count}-й раз**", "inline": True},
                    {"name": "Оборот 24ч", "value": f"**${event.volume_24h_usd:,.0f}**", "inline": True},
                ],
                "footer": {"text": f"{event.timestamp_utc} UTC"},
            }
        ],
    }
    ok, _ = await _post_discord_webhook(webhook_url, payload, session=session)
    return ok


async def send_robot_discord(
    webhook_url: str,
    event: RobotEvent,
    session: Optional[aiohttp.ClientSession] = None,
) -> bool:
    """Отправляет аккуратную, легко читаемую карточку Покупаша / Продаваша в Discord."""
    is_buy = event.side == RobotSide.BUY
    side_emoji = "🟢" if is_buy else "🔴"
    label = "ПОКУПАШ" if is_buy else "ПРОДАВАШ"
    status_raw = (event.event_status or "CONFIRMED").upper()
    market_ru = "Спот" if str(event.market_type).upper() == "SPOT" else "Фьюч"

    if status_raw == "ACCELERATING":
        title = f"⚡ УСКОРЕНИЕ · {side_emoji} {label} | {event.symbol} ({event.exchange} {market_ru})"
        color = COLOR_GREEN if is_buy else COLOR_RED
    elif status_raw == "TERMINATED":
        title = f"🏁 ЗАВЕРШЁН · {side_emoji} {label} | {event.symbol} ({event.exchange} {market_ru})"
        color = COLOR_BLUE
    else:
        title = f"🤖 {side_emoji} {label} | {event.symbol} ({event.exchange} {market_ru})"
        color = COLOR_GREEN if is_buy else COLOR_RED

    dur_sec = max(0.0, float(event.activity_duration_sec))
    dur_str = f"{int(dur_sec // 60)}м {int(dur_sec % 60)}с" if dur_sec >= 60.0 else f"{dur_sec:.0f}с"

    payload = {
        "username": "Покупаш / Продаваш",
        "embeds": [
            {
                "title": title,
                "color": color,
                "fields": [
                    {
                        "name": f"{side_emoji} Объём (60с)",
                        "value": f"**${event.total_usd:,.0f}** (ускор. **×{event.volume_acceleration:.1f}**)",
                        "inline": True,
                    },
                    {
                        "name": "Дельта",
                        "value": f"**${event.delta_usd:+,.0f}**",
                        "inline": True,
                    },
                    {
                        "name": "Цена / Импакт",
                        "value": f"`{event.price:g}` (**{event.price_impact_pct:+.2f}%**)",
                        "inline": True,
                    },
                    {
                        "name": "Исполнения",
                        "value": f"**{event.prints_count} шт** · ~${event.avg_print_usd:,.0f} ({event.execution_frequency_per_min:.0f}/мин)",
                        "inline": True,
                    },
                    {
                        "name": "Уверенность",
                        "value": f"**{event.confidence * 100:.0f}%** · длит. **{dur_str}**",
                        "inline": True,
                    },
                    {
                        "name": "Оборот 24ч",
                        "value": f"**${event.volume_24h_usd:,.0f}**",
                        "inline": True,
                    },
                ],
                "footer": {
                    "text": f"{event.absorption_status or label} · {event.timestamp_utc} UTC"
                },
            }
        ],
    }
    ok, _ = await _post_discord_webhook(webhook_url, payload, session=session)
    return ok


async def send_density_discord(
    webhook_url: str,
    event: DensityEvent,
    session: Optional[aiohttp.ClientSession] = None,
) -> bool:
    """Отправляет карточку (Embed) крупной плотности в стакане в Discord-канал."""
    is_bid = event.side == DensitySide.BID
    side_emoji = "🟢" if is_bid else "🔴"
    side_lbl = "BID (Поддержка)" if is_bid else "ASK (Сопротивление)"
    age_txt = format_duration_ru(event.age_sec)
    status_str = str(getattr(event, "status", "CONFIRMED") or "CONFIRMED").upper()
    score_val = float(getattr(event, "density_score", 0.0) or 0.0)
    if status_str == "OBSERVING":
        prefix = f"👀 НАБЛЮДЕНИЕ (OBSERVING · {age_txt})"
    elif event.is_repeat:
        prefix = f"🔁 ПЛОТНОСТЬ ВСЁ ЕЩЁ СТОИТ ({age_txt})"
    else:
        prefix = "🧱 ПЛОТНОСТЬ"
    score_part = f" · Score **{score_val:.0f}/100**" if score_val > 0 else ""
    payload = {
        "username": "Density Screener",
        "embeds": [
            {
                "title": f"{prefix} | {event.symbol} · ${event.wall_usd:,.0f}",
                "color": COLOR_BLUE if status_str == "OBSERVING" else (COLOR_GREEN if is_bid else COLOR_RED),
                "fields": [
                    {"name": "Биржа / Рынок", "value": f"**{event.exchange}** ({event.market})", "inline": True},
                    {"name": "Сторона", "value": f"{side_emoji} **{side_lbl}**", "inline": True},
                    {"name": "Цена плотности", "value": f"`{event.wall_price:g}`", "inline": True},
                    {"name": "Осталось до плотности", "value": f"**{event.dist_pct:g}%** (тек. `{event.current_price:g}`)", "inline": True},
                    {"name": "Стоит / Аномалия", "value": f"**{age_txt}** · **×{event.ratio:g}**{score_part}", "inline": True},
                    {"name": "Оборот 24ч", "value": f"**${event.volume_24h_usd:,.0f}**", "inline": True},
                ],
                "footer": {"text": f"Density {event.market} [{status_str}] · {event.timestamp_utc} UTC"},
            }
        ],
    }
    ok, _ = await _post_discord_webhook(webhook_url, payload, session=session)
    return ok


async def send_zaval_discord(
    webhook_url: str,
    event: ZavalEvent,
    session: Optional[aiohttp.ClientSession] = None,
) -> bool:
    """Отправляет карточку (Embed) «Завал стакана» в Discord-канал."""
    is_bid = event.side == DensitySide.BID
    side_emoji = "🟢" if is_bid else "🔴"
    side_lbl = "BID · Завал снизу (отскок в LONG)" if is_bid else "ASK · Завал сверху (отскок в SHORT)"
    age_txt = format_duration_ru(event.age_sec)
    payload = {
        "username": "Zaval Screener",
        "embeds": [
            {
                "title": f"🏔 ЗАВАЛ СТАКАНА | {event.symbol} · ${event.total_usd:,.0f}",
                "color": COLOR_GREEN if is_bid else COLOR_RED,
                "fields": [
                    {"name": "Биржа / Рынок", "value": f"**{event.exchange}** ({event.market})", "inline": True},
                    {"name": "Сторона", "value": f"{side_emoji} **{side_lbl}**", "inline": True},
                    {"name": "Зона завала", "value": f"**{event.min_dist_pct:g}% – {event.max_dist_pct:g}%** ({event.levels_count} плотн.)", "inline": True},
                    {"name": "Перекос сторон", "value": f"**×{event.imbalance:g}** (против ${event.opp_total_usd:,.0f})", "inline": True},
                    {"name": "Доля к 24ч / Держится", "value": f"**{event.vol_share_pct:g}%** от 24ч · **{age_txt}**", "inline": True},
                    {"name": "Тек. цена / 24ч", "value": f"`{event.current_price:g}` · **${event.volume_24h_usd:,.0f}**", "inline": True},
                ],
                "footer": {"text": f"Zaval {event.market} · {event.timestamp_utc} UTC"},
            }
        ],
    }
    ok, _ = await _post_discord_webhook(webhook_url, payload, session=session)
    return ok


async def send_startup_discord(
    webhook_urls: List[str],
    commit_sha: str,
    now_utc: str,
    robot_cfg: Dict[str, Any],
    session: Optional[aiohttp.ClientSession] = None,
    changelog: Optional[List[str]] = None,
    density_cfg: Optional[Dict[str, Any]] = None,
    zaval_cfg: Optional[Dict[str, Any]] = None,
) -> None:
    """Отправляет подробное уведомление о запуске/обновлении бота со списком изменений и всех функций."""
    unique_urls = list(dict.fromkeys(u for u in webhook_urls if is_valid_discord_webhook(u)))
    if not unique_urls:
        return

    ver_line = f"Версия: `{commit_sha}` · " if commit_sha else ""
    d_cfg = density_cfg or {}
    z_cfg = zaval_cfg or {}
    den_age = float(d_cfg.get("min_age_sec", 300))
    den_dist = float(d_cfg.get("max_dist_pct", 10))
    zav_ex_cnt = len(z_cfg.get("exchanges", [])) or 4

    changes_block = ""
    if changelog:
        changes_lines = "\n".join(f"• {item}" for item in changelog)
        changes_block = f"\n\n**🆕 Что обновлено:**\n{changes_lines}"

    desc = (
        f"{ver_line}Запуск: `{now_utc}`\n\n"
        f"**📡 Активные модули:**\n"
        f"• ⚡ **Аптики** (WebSocket · 7 бирж): активны\n"
        f"• 🤖 **Покупаш / Продаваш** (11 WS · Спот: Binance, BinanceAlpha, Bybit, OKX, Bitget; Спот+Фьюч: Gate, Aster, KuCoin): "
        f"от **${max(60000.0, float(robot_cfg.get('min_total_usd', 60000))):,.0f}** / 60с + ускорение к 5м/10м + ценовой импакт\n"
        f"• 🧱 **Плотности** (8 бирж · Фьюч+Спот + BinanceAlpha): анти-ММ + анти-фантом, выдержка **{den_age:g}с**, дист. ≤**{den_dist:g}%**\n"
        f"• 🏔 **Завал стакана** (отдельный модуль · {zav_ex_cnt} бирж + вкладка в Mini App): активен"
        f"{changes_block}"
    )
    payload = {
        "username": "Статус Скринера",
        "embeds": [
            {
                "title": "🚀 Бот обновлён и запущен!",
                "description": desc,
                "color": COLOR_BLUE,
                "footer": {"text": "Скринер работает 24/7 · Все алерты на русском"},
            }
        ],
    }
    for url in unique_urls:
        await _post_discord_webhook(url, payload, session=session)


async def send_test_discord(
    webhook_url: str,
    label: str = "Общий канал",
    session: Optional[aiohttp.ClientSession] = None,
) -> Tuple[bool, str]:
    """Отправляет тестовое сообщение в Discord для проверки вебхука."""
    payload = {
        "username": "Uptick & Robot Screener",
        "embeds": [
            {
                "title": f"✅ Тест Discord ({label})",
                "description": "Вебхук подключён успешно! Новые алерты будут приходить в этот канал.",
                "color": COLOR_GREEN,
            }
        ],
    }
    return await _post_discord_webhook(webhook_url, payload, session=session)
