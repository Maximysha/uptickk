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
    payload = {
        "username": "Uptick Screener",
        "embeds": [
            {
                "title": f"🚨 ЕБАТЬ АПТИК | {side_emoji} {event.symbol} ({event.exchange})",
                "color": COLOR_GREEN if is_long else COLOR_RED,
                "fields": [
                    {"name": "Биржа", "value": f"**{event.exchange}**", "inline": True},
                    {"name": "Направление", "value": f"{side_emoji} **{event.side.value}**", "inline": True},
                    {"name": "Цена", "value": f"`{event.price:g}`", "inline": True},
                    {"name": "Плотность (вставляет)", "value": f"🧱 **${event.wall_usd:,.0f}** ({qty_str})", "inline": True},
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
    """
    Отправляет структурированное уведомление ПОДТВЕРЖДЁННЫЙ ПОКУПАШ / ПРОДАВАШ
    полностью на русском языке в Discord-канал.
    """
    is_buy = event.side == RobotSide.BUY
    side_emoji = "🟢" if is_buy else "🔴"
    direction_ru = "ПОКУПАШ (ПОКУПАТЕЛЬ)" if is_buy else "ПРОДАВАШ (ПРОДАВЕЦ)"
    notif_type = "ПОДТВЕРЖДЁННЫЙ ПОКУПАШ" if is_buy else "ПОДТВЕРЖДЁННЫЙ ПРОДАВАШ"
    status_raw = (event.event_status or "CONFIRMED").upper()
    status_map = {
        "CONFIRMED": "ПОДТВЕРЖДЁН",
        "ACCELERATING": "УСКОРЕНИЕ",
        "TERMINATED": "ЗАВЕРШЁН",
    }
    status_ru = status_map.get(status_raw, status_raw)
    market_ru = "СПОТ" if str(event.market_type).upper() == "SPOT" else "ФЬЮЧЕРСЫ"
    if status_raw == "TERMINATED":
        color = COLOR_BLUE
    else:
        color = COLOR_GREEN if is_buy else COLOR_RED

    dur_sec = max(0.0, float(event.activity_duration_sec))
    if dur_sec >= 60.0:
        dur_str = f"{int(dur_sec // 60)}м {int(dur_sec % 60)}с"
    else:
        dur_str = f"{dur_sec:.1f}с"

    conf_list = event.independent_confirmations or []
    conf_text = "; ".join(conf_list) if conf_list else "Мульти-оконное статистическое подтверждение"
    explanation = event.explanation or (
        f"Обнаружена вероятная алгоритмическая активность ({'покупатель' if is_buy else 'продавец'}) "
        f"по статистически значимому направленному потоку сделок."
    )

    body = (
        f"БИРЖА: {event.exchange}\n"
        f"РЫНОК: {market_ru}\n"
        f"ПАРА: {event.symbol}\n"
        f"НАПРАВЛЕНИЕ: {direction_ru}\n"
        f"ID СОБЫТИЯ: {event.event_id or 'Н/Д'}\n"
        f"ВРЕМЯ АКТИВАЦИИ: {event.activation_time_utc or event.timestamp_utc}\n"
        f"ДЛИТЕЛЬНОСТЬ АКТИВНОСТИ: {dur_str}\n"
        f"АГРЕССИВНЫЙ ОБЪЁМ USD: ${event.total_usd:,.0f}\n"
        f"КОЛ-ВО ИСПОЛНЕНИЙ: {event.prints_count}\n"
        f"СРЕДНИЙ РАЗМЕР ПРИНТА: ${event.avg_print_usd:,.0f}\n"
        f"ЧАСТОТА ИСПОЛНЕНИЙ: {event.execution_frequency_per_min:.1f}/мин (мед. {event.avg_interval_sec:g}с)\n"
        f"ДЕЛЬТА: ${event.delta_usd:+,.0f}\n"
        f"УСКОРЕНИЕ ОБЪЁМА: {event.volume_acceleration:.2f}x\n"
        f"ОЦЕНКА АНОМАЛИИ: {event.statistical_anomaly_score:.2f} (BH-FDR q={event.fdr_q_value:.4f})\n"
        f"ВЛИЯНИЕ НА ЦЕНУ: {event.price_impact_pct:+.3f}% (цена {event.price:g})\n"
        f"СТАТУС АБСОРБЦИИ: {event.absorption_status or 'Н/Д'}\n"
        f"НЕЗАВИСИМЫЕ ПОДТВЕРЖДЕНИЯ: {len(conf_list)} ({conf_text})\n"
        f"УВЕРЕННОСТЬ: {event.confidence * 100:.1f}%\n"
        f"СТАТУС СОБЫТИЯ: {status_ru}\n\n"
        f"{explanation}"
    )

    payload = {
        "username": "Детектор Алгоритмов",
        "embeds": [
            {
                "title": f"{side_emoji} {notif_type} | {event.exchange} ({market_ru}) · {event.symbol}",
                "description": f"```\n{body}\n```",
                "color": color,
                "footer": {"text": f"Событие {event.event_id or 'Н/Д'} · {event.timestamp_utc} UTC"},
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
    prefix = f"🔁 ПЛОТНОСТЬ ВСЁ ЕЩЁ СТОИТ ({age_txt})" if event.is_repeat else "🧱 ПЛОТНОСТЬ"
    payload = {
        "username": "Density Screener",
        "embeds": [
            {
                "title": f"{prefix} | {event.symbol} · ${event.wall_usd:,.0f}",
                "color": COLOR_GREEN if is_bid else COLOR_RED,
                "fields": [
                    {"name": "Биржа / Рынок", "value": f"**{event.exchange}** ({event.market})", "inline": True},
                    {"name": "Сторона", "value": f"{side_emoji} **{side_lbl}**", "inline": True},
                    {"name": "Цена плотности", "value": f"`{event.wall_price:g}`", "inline": True},
                    {"name": "Осталось до плотности", "value": f"**{event.dist_pct:g}%** (тек. `{event.current_price:g}`)", "inline": True},
                    {"name": "Стоит / Аномалия", "value": f"**{age_txt}** · **×{event.ratio:g}** к стакану", "inline": True},
                    {"name": "Оборот 24ч", "value": f"**${event.volume_24h_usd:,.0f}**", "inline": True},
                ],
                "footer": {"text": f"Density {event.market} · {event.timestamp_utc} UTC"},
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
) -> None:
    """Отправляет уведомление о запуске/обновлении бота в уникальные Discord-каналы."""
    unique_urls = list(dict.fromkeys(u for u in webhook_urls if is_valid_discord_webhook(u)))
    if not unique_urls:
        return

    ver_line = f"Версия: `{commit_sha}`\n" if commit_sha else ""
    desc = (
        f"{ver_line}"
        f"Время запуска: `{now_utc}`\n"
        f"• ⚡ Аптики (WebSocket · 7 бирж): активны\n"
        f"• 🤖 Покупаш/Продаваш (WebSocket · {len(robot_cfg.get('exchanges', []))} бирж): "
        f"от **${float(robot_cfg.get('min_total_usd', 25000)):,.0f}** / {float(robot_cfg.get('window_sec', 25)):g}с\n"
        f"• 🧱 Плотности (7 бирж · Фьюч+Спот): активны"
    )
    payload = {
        "username": "Screener Status",
        "embeds": [
            {
                "title": "🚀 Бот обновлён и запущен!",
                "description": desc,
                "color": COLOR_BLUE,
                "footer": {"text": "Скринер работает 24/7"},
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
