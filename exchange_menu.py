"""
Интерактивное Telegram-меню /exchanges для независимой настройки каждой биржи
и глобальных параметров (Global Settings) скринера плотностей.
"""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from aiogram import Dispatcher, F, types
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from density_config import ExchangeSettingsStore, VALID_MODES

logger = logging.getLogger("uptick_bot.exchange_menu")

# user_id -> (scope, exchange_id, market_type, param_name, prompt_hint)
# scope: "GLOBAL" | "EXCHANGE" | "MARKET" | "PAIR_INPUT" | "WEIGHTS_INPUT"
_pending_input: Dict[int, Tuple[str, str, str, str]] = {}


def _status_badge(val: bool) -> str:
    return "✅ ON" if val else "❌ OFF"


def _build_exchanges_list_text_and_kb(store: ExchangeSettingsStore) -> Tuple[str, InlineKeyboardMarkup]:
    lines = ["🏛 <b>Индивидуальные настройки бирж (Плотности)</b>\n"]
    rows: List[List[InlineKeyboardButton]] = []
    ex_list = store.get_exchanges()
    for ex in ex_list:
        en = store.is_exchange_enabled(ex)
        eff = store.resolve(ex)
        sp = "S" if eff.get("spot_enabled", True) else "-"
        ft = "F" if eff.get("futures_enabled", True) else "-"
        ct = int(round(float(eff.get("confirmation_time_sec", 300))))
        sc = int(round(float(eff.get("min_density_score", 65))))
        st_lbl = "ON" if en else "OFF"
        lines.append(f"• <b>{ex}</b> — <b>{st_lbl}</b> ({sp}/{ft} · {ct}с · Score ≥{sc})")
        rows.append([InlineKeyboardButton(text=f"{'🟢' if en else '🔴'} {ex} — {st_lbl}", callback_data=f"exm:open:{ex}")])

    rows.append([InlineKeyboardButton(text="🌐 Global Settings (По умолчанию)", callback_data="exm:global")])
    lines.append("\nВыберите биржу для настройки или Global Settings:")
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def _build_exchange_menu(store: ExchangeSettingsStore, ex: str) -> Tuple[str, InlineKeyboardMarkup]:
    eff = store.resolve(ex)
    eff_sp = store.resolve(ex, "Spot")
    eff_ft = store.resolve(ex, "Futures")
    en = bool(eff.get("enabled", True))
    text = (
        f"⚙️ <b>Настройки биржи: {ex}</b>\n\n"
        f"• Статус: <b>{'ON' if en else 'OFF'}</b> | Режим: <b>{eff.get('mode', 'Balanced')}</b>\n"
        f"• Spot: <b>{'ON' if eff_sp.get('spot_enabled', True) else 'OFF'}</b> (от ${eff_sp['min_wall_usd']:,.0f}) | "
        f"Futures: <b>{'ON' if eff_ft.get('futures_enabled', True) else 'OFF'}</b> (от ${eff_ft['min_wall_usd']:,.0f})\n"
        f"• Confirmation Time: <b>{eff['confirmation_time_sec']:g}с</b> | Дистанция: ≤<b>{eff['max_dist_pct']:g}%</b>\n"
        f"• Density Score: ≥<b>{eff['min_density_score']:g}/100</b> | Уведомления: <b>{'ON' if eff['notify_enabled'] else 'OFF'}</b>\n"
        f"• BUY: <b>{'ON' if eff['buy_enabled'] else 'OFF'}</b> | SELL: <b>{'ON' if eff['sell_enabled'] else 'OFF'}</b>\n\n"
        "Все изменения применяются <b>только к этой бирже</b>."
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="1. Основные настройки", callback_data=f"exm:sec:basic:{ex}"),
                InlineKeyboardButton(text="2. Spot / Futures", callback_data=f"exm:sec:market:{ex}"),
            ],
            [
                InlineKeyboardButton(text="3. Мин. размер ($)", callback_data=f"exm:sec:wall:{ex}"),
                InlineKeyboardButton(text="4. Confirmation Time", callback_data=f"exm:sec:conf:{ex}"),
            ],
            [
                InlineKeyboardButton(text="5. Фильтры", callback_data=f"exm:sec:filters:{ex}"),
                InlineKeyboardButton(text="6. Density Score", callback_data=f"exm:sec:score:{ex}"),
            ],
            [
                InlineKeyboardButton(text="7. BUY / SELL", callback_data=f"exm:sec:side:{ex}"),
                InlineKeyboardButton(text="8. Уведомления", callback_data=f"exm:sec:notify:{ex}"),
            ],
            [
                InlineKeyboardButton(text="9. ♻️ Сбросить настройки", callback_data=f"exm:reset:{ex}"),
                InlineKeyboardButton(text="10. 💾 Сохранить изменения", callback_data=f"exm:save:{ex}"),
            ],
            [InlineKeyboardButton(text="⬅️ К списку бирж", callback_data="exm:list")],
        ]
    )
    return text, kb


def _build_section_menu(store: ExchangeSettingsStore, sec: str, ex: str) -> Tuple[str, InlineKeyboardMarkup]:
    eff = store.resolve(ex)
    back = [InlineKeyboardButton(text=f"⬅️ Назад ({ex})", callback_data=f"exm:open:{ex}")]

    if sec == "basic":
        excl = ", ".join(eff.get("excluded_coins") or []) or "нет"
        pairs = ", ".join(eff.get("allowed_pairs") or []) or "все"
        text = (
            f"📌 <b>{ex} — 1. Основные настройки</b>\n\n"
            f"• Биржа: <b>{_status_badge(eff['enabled'])}</b>\n"
            f"• Макс. дистанция: <b>{eff['max_dist_pct']:g}%</b>\n"
            f"• Мин. 24ч оборот: <b>${eff['min_vol24h']:,.0f}</b>\n"
            f"• Выбранные пары: <code>{pairs}</code>\n"
            f"• Исключённые монеты: <code>{excl}</code>"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text=f"Биржа: {_status_badge(eff['enabled'])}", callback_data=f"exm:tog:{ex}:enabled:basic")],
                [
                    InlineKeyboardButton(text="📏 Изм. макс. дистанцию (%)", callback_data=f"exm:ask:EXCHANGE:{ex}::max_dist_pct"),
                    InlineKeyboardButton(text="💵 Мин. 24ч оборот ($)", callback_data=f"exm:ask:EXCHANGE:{ex}::min_vol24h"),
                ],
                [
                    InlineKeyboardButton(text="🎯 Выбрать пары", callback_data=f"exm:ask:EXCHANGE:{ex}::allowed_pairs"),
                    InlineKeyboardButton(text="🚫 Исключить монеты", callback_data=f"exm:ask:EXCHANGE:{ex}::excluded_coins"),
                ],
                [InlineKeyboardButton(text="🔧 Настройка конкретной пары (PAIR:USDT)", callback_data=f"exm:ask:PAIR_INPUT:{ex}:Futures:min_wall_usd")],
                back,
            ]
        )
        return text, kb

    if sec == "market":
        sp = store.resolve(ex, "Spot")
        ft = store.resolve(ex, "Futures")
        text = (
            f"🔀 <b>{ex} — 2. Spot / Futures (независимые настройки)</b>\n\n"
            f"• <b>Spot:</b> {_status_badge(sp['spot_enabled'])} · мин. <b>${sp['min_wall_usd']:,.0f}</b> · выдержка <b>{sp['confirmation_time_sec']:g}с</b>\n"
            f"• <b>Futures:</b> {_status_badge(ft['futures_enabled'])} · мин. <b>${ft['min_wall_usd']:,.0f}</b> · выдержка <b>{ft['confirmation_time_sec']:g}с</b>"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text=f"Spot: {_status_badge(sp['spot_enabled'])}", callback_data=f"exm:tog:{ex}:spot_enabled:market"),
                    InlineKeyboardButton(text=f"Futures: {_status_badge(ft['futures_enabled'])}", callback_data=f"exm:tog:{ex}:futures_enabled:market"),
                ],
                [
                    InlineKeyboardButton(text="💵 Spot Мин. $", callback_data=f"exm:ask:MARKET:{ex}:Spot:min_wall_usd"),
                    InlineKeyboardButton(text="💵 Futures Мин. $", callback_data=f"exm:ask:MARKET:{ex}:Futures:min_wall_usd"),
                ],
                [
                    InlineKeyboardButton(text="⏱ Spot Conf Time", callback_data=f"exm:ask:MARKET:{ex}:Spot:confirmation_time_sec"),
                    InlineKeyboardButton(text="⏱ Futures Conf Time", callback_data=f"exm:ask:MARKET:{ex}:Futures:confirmation_time_sec"),
                ],
                back,
            ]
        )
        return text, kb

    if sec == "wall":
        sp = store.resolve(ex, "Spot")
        ft = store.resolve(ex, "Futures")
        text = (
            f"💰 <b>{ex} — 3. Минимальный размер плотности (USDT)</b>\n\n"
            f"• Общий для биржи: <b>${eff['min_wall_usd']:,.0f}</b>\n"
            f"• Spot: <b>${sp['min_wall_usd']:,.0f}</b> | Futures: <b>${ft['min_wall_usd']:,.0f}</b>"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="$100K", callback_data=f"exm:set:{ex}:min_wall_usd:100000:wall"),
                    InlineKeyboardButton(text="$300K", callback_data=f"exm:set:{ex}:min_wall_usd:300000:wall"),
                    InlineKeyboardButton(text="$500K", callback_data=f"exm:set:{ex}:min_wall_usd:500000:wall"),
                    InlineKeyboardButton(text="$900K", callback_data=f"exm:set:{ex}:min_wall_usd:900000:wall"),
                ],
                [InlineKeyboardButton(text="✏️ Ввести свою сумму (USDT)", callback_data=f"exm:ask:EXCHANGE:{ex}::min_wall_usd")],
                back,
            ]
        )
        return text, kb

    if sec == "conf":
        text = (
            f"⏱ <b>{ex} — 4. Confirmation Time и стабильность</b>\n\n"
            f"• Confirmation Time: <b>{eff['confirmation_time_sec']:g} сек</b>\n"
            f"• Допустимое изм. объёма: <b>±{eff['max_volume_change_pct']:g}%</b>\n"
            f"• Допустимый сдвиг цены: <b>{eff['max_price_move_pct']:g}%</b>"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="60с", callback_data=f"exm:set:{ex}:confirmation_time_sec:60:conf"),
                    InlineKeyboardButton(text="180с", callback_data=f"exm:set:{ex}:confirmation_time_sec:180:conf"),
                    InlineKeyboardButton(text="300с (5м)", callback_data=f"exm:set:{ex}:confirmation_time_sec:300:conf"),
                    InlineKeyboardButton(text="600с", callback_data=f"exm:set:{ex}:confirmation_time_sec:600:conf"),
                ],
                [InlineKeyboardButton(text="✏️ Ввести Confirmation Time (сек)", callback_data=f"exm:ask:EXCHANGE:{ex}::confirmation_time_sec")],
                [
                    InlineKeyboardButton(text="📊 Изм. объёма (%)", callback_data=f"exm:ask:EXCHANGE:{ex}::max_volume_change_pct"),
                    InlineKeyboardButton(text="📐 Сдвиг цены (%)", callback_data=f"exm:ask:EXCHANGE:{ex}::max_price_move_pct"),
                ],
                back,
            ]
        )
        return text, kb

    if sec == "filters":
        flt_items = [
            ("filter_moving_wall", "Moving Wall"),
            ("filter_spoof_behavior", "Spoof-like Behavior"),
            ("filter_flash_wall", "Flash Wall"),
            ("filter_reappearing_wall", "Reappearing Wall"),
            ("analyze_cancellations", "Анализ отмен"),
            ("analyze_executions", "Анализ исполнений"),
            ("detect_absorption", "Absorption"),
            ("cross_exchange_confirm", "Подтв. на др. биржах"),
        ]
        text = f"🛡 <b>{ex} — 5. Фильтры подтверждения</b>\n\nВключайте или выключайте каждый фильтр независимо для <b>{ex}</b>:"
        rows = []
        for i in range(0, len(flt_items), 2):
            row_btns = []
            for key, lbl in flt_items[i : i + 2]:
                row_btns.append(
                    InlineKeyboardButton(
                        text=f"{'✅' if eff.get(key) else '❌'} {lbl}",
                        callback_data=f"exm:tog:{ex}:{key}:filters",
                    )
                )
            rows.append(row_btns)
        rows.append(back)
        return text, InlineKeyboardMarkup(inline_keyboard=rows)

    if sec == "score":
        w = eff.get("score_weights") or {}
        text = (
            f"🎯 <b>{ex} — 6. Density Score и режим</b>\n\n"
            f"• Режим: <b>{eff.get('mode', 'Balanced')}</b>\n"
            f"• Мин. Density Score: <b>{eff['min_density_score']:g} / 100</b>\n"
            f"• Веса: size={w.get('size',25):g}, age={w.get('age',20):g}, stab={w.get('stability',15):g}, "
            f"ratio={w.get('ratio',15):g}, dist={w.get('distance',10):g}, cross={w.get('cross_exchange',8):g}, abs={w.get('absorption',7):g}"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="Strict", callback_data=f"exm:mode:{ex}:Strict"),
                    InlineKeyboardButton(text="Balanced", callback_data=f"exm:mode:{ex}:Balanced"),
                    InlineKeyboardButton(text="Aggressive", callback_data=f"exm:mode:{ex}:Aggressive"),
                    InlineKeyboardButton(text="Custom", callback_data=f"exm:mode:{ex}:Custom"),
                ],
                [
                    InlineKeyboardButton(text="Score 60", callback_data=f"exm:set:{ex}:min_density_score:60:score"),
                    InlineKeyboardButton(text="Score 75", callback_data=f"exm:set:{ex}:min_density_score:75:score"),
                    InlineKeyboardButton(text="Score 85", callback_data=f"exm:set:{ex}:min_density_score:85:score"),
                ],
                [InlineKeyboardButton(text="✏️ Ввести Мин. Score (0–100)", callback_data=f"exm:ask:EXCHANGE:{ex}::min_density_score")],
                [InlineKeyboardButton(text="⚖️ Задать веса (напр. size=30,age=25)", callback_data=f"exm:ask:WEIGHTS_INPUT:{ex}::score_weights")],
                back,
            ]
        )
        return text, kb

    if sec == "side":
        text = (
            f"🟢🔴 <b>{ex} — 7. Раздельные настройки BUY / SELL</b>\n\n"
            f"• <b>BUY (BID):</b> {_status_badge(eff['buy_enabled'])} · мин. ${eff['buy_min_wall_usd'] or eff['min_wall_usd']:,.0f} · Score ≥{eff['buy_min_score'] or eff['min_density_score']:g}\n"
            f"• <b>SELL (ASK):</b> {_status_badge(eff['sell_enabled'])} · мин. ${eff['sell_min_wall_usd'] or eff['min_wall_usd']:,.0f} · Score ≥{eff['sell_min_score'] or eff['min_density_score']:g}"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text=f"BUY: {_status_badge(eff['buy_enabled'])}", callback_data=f"exm:tog:{ex}:buy_enabled:side"),
                    InlineKeyboardButton(text=f"SELL: {_status_badge(eff['sell_enabled'])}", callback_data=f"exm:tog:{ex}:sell_enabled:side"),
                ],
                [
                    InlineKeyboardButton(text="💵 BUY Мин. $", callback_data=f"exm:ask:EXCHANGE:{ex}::buy_min_wall_usd"),
                    InlineKeyboardButton(text="💵 SELL Мин. $", callback_data=f"exm:ask:EXCHANGE:{ex}::sell_min_wall_usd"),
                ],
                [
                    InlineKeyboardButton(text="🎯 BUY Score", callback_data=f"exm:ask:EXCHANGE:{ex}::buy_min_score"),
                    InlineKeyboardButton(text="🎯 SELL Score", callback_data=f"exm:ask:EXCHANGE:{ex}::sell_min_score"),
                ],
                back,
            ]
        )
        return text, kb

    # notify
    text = (
        f"🔔 <b>{ex} — 8. Уведомления</b>\n\n"
        f"• Уведомления: <b>{_status_badge(eff['notify_enabled'])}</b>\n"
        f"• Только подтверждённые: <b>{_status_badge(eff['notify_confirmed_only'])}</b>\n"
        f"• Предварительные OBSERVING: <b>{_status_badge(eff['notify_observing'])}</b>\n"
        f"• Мин. Score для алерта: <b>{eff['notify_min_score']:g}</b>\n"
        f"• BUY алерты: <b>{_status_badge(eff['notify_buy'])}</b> | SELL алерты: <b>{_status_badge(eff['notify_sell'])}</b>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"Уведомления: {_status_badge(eff['notify_enabled'])}", callback_data=f"exm:tog:{ex}:notify_enabled:notify")],
            [
                InlineKeyboardButton(text=f"Только подтв.: {_status_badge(eff['notify_confirmed_only'])}", callback_data=f"exm:tog:{ex}:notify_confirmed_only:notify"),
                InlineKeyboardButton(text=f"OBSERVING: {_status_badge(eff['notify_observing'])}", callback_data=f"exm:tog:{ex}:notify_observing:notify"),
            ],
            [
                InlineKeyboardButton(text=f"BUY: {_status_badge(eff['notify_buy'])}", callback_data=f"exm:tog:{ex}:notify_buy:notify"),
                InlineKeyboardButton(text=f"SELL: {_status_badge(eff['notify_sell'])}", callback_data=f"exm:tog:{ex}:notify_sell:notify"),
            ],
            [InlineKeyboardButton(text="✏️ Мин. Score для уведомления", callback_data=f"exm:ask:EXCHANGE:{ex}::notify_min_score")],
            back,
        ]
    )
    return text, kb


def _build_global_menu(store: ExchangeSettingsStore) -> Tuple[str, InlineKeyboardMarkup]:
    g = store.global_settings
    text = (
        "🌐 <b>Global Settings (Глобальные настройки по умолчанию)</b>\n\n"
        f"• Confirmation Time: <b>{g['confirmation_time_sec']:g} сек</b>\n"
        f"• Мин. размер плотности: <b>${g['min_wall_usd']:,.0f}</b>\n"
        f"• Мин. Density Score: <b>{g['min_density_score']:g} / 100</b>\n"
        f"• Макс. дистанция: <b>{g['max_dist_pct']:g}%</b>\n\n"
        "<i>Изменение глобальных настроек НЕ перезаписывает индивидуальные настройки отдельных бирж, рынков и пар.</i>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="⏱ Global Confirmation Time", callback_data="exm:ask:GLOBAL:::confirmation_time_sec"),
                InlineKeyboardButton(text="💰 Global Min Density ($)", callback_data="exm:ask:GLOBAL:::min_wall_usd"),
            ],
            [
                InlineKeyboardButton(text="🎯 Global Min Score", callback_data="exm:ask:GLOBAL:::min_density_score"),
                InlineKeyboardButton(text="📏 Global Max Dist (%)", callback_data="exm:ask:GLOBAL:::max_dist_pct"),
            ],
            [InlineKeyboardButton(text="💾 Сохранить Global Settings", callback_data="exm:save:GLOBAL")],
            [InlineKeyboardButton(text="⬅️ К списку бирж", callback_data="exm:list")],
        ]
    )
    return text, kb


def register_exchange_menu(
    dp: Dispatcher,
    store: ExchangeSettingsStore,
    persist_cb: Callable[[], Awaitable[None]],
) -> None:
    """Подключает команду /exchanges, inline-кнопки и валидацию ручного ввода."""

    @dp.message(Command("exchanges"))
    async def cmd_exchanges(message: types.Message) -> None:
        if message.from_user:
            _pending_input.pop(message.from_user.id, None)
        text, kb = _build_exchanges_list_text_and_kb(store)
        await message.answer(text, parse_mode="HTML", reply_markup=kb)

    @dp.callback_query(F.data.startswith("exm:"))
    async def cb_exchange_menu(query: types.CallbackQuery) -> None:
        if not query.data or not query.message:
            return
        parts = query.data.split(":")
        action = parts[1] if len(parts) > 1 else ""
        uid = query.from_user.id if query.from_user else 0

        if action == "list":
            _pending_input.pop(uid, None)
            text, kb = _build_exchanges_list_text_and_kb(store)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer()
            return

        if action == "global":
            _pending_input.pop(uid, None)
            text, kb = _build_global_menu(store)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer()
            return

        if action == "open" and len(parts) >= 3:
            ex = parts[2]
            _pending_input.pop(uid, None)
            text, kb = _build_exchange_menu(store, ex)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer()
            return

        if action == "sec" and len(parts) >= 4:
            sec, ex = parts[2], parts[3]
            text, kb = _build_section_menu(store, sec, ex)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer()
            return

        if action == "tog" and len(parts) >= 5:
            ex, param, sec = parts[2], parts[3], parts[4]
            cur = bool(store.resolve(ex).get(param, True))
            if param == "spot_enabled":
                store.set_market(ex, "Spot", "spot_enabled", not bool(store.resolve(ex, "Spot").get("spot_enabled", True)))
            elif param == "futures_enabled":
                store.set_market(ex, "Futures", "futures_enabled", not bool(store.resolve(ex, "Futures").get("futures_enabled", True)))
            else:
                store.set_exchange(ex, param, not cur)
            await persist_cb()
            text, kb = _build_section_menu(store, sec, ex)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer("Обновлено ✅")
            return

        if action == "set" and len(parts) >= 6:
            ex, param, raw_val, sec = parts[2], parts[3], parts[4], parts[5]
            ok, err = store.set_exchange(ex, param, raw_val)
            if ok:
                await persist_cb()
                text, kb = _build_section_menu(store, sec, ex)
                await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
                await query.answer("Применено ✅")
            else:
                await query.answer(f"Ошибка: {err}", show_alert=True)
            return

        if action == "mode" and len(parts) >= 4:
            ex, mode = parts[2], parts[3]
            ok, msg = store.apply_mode_preset(ex, mode)
            if ok:
                await persist_cb()
                text, kb = _build_section_menu(store, "score", ex)
                await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
                await query.answer(msg)
            else:
                await query.answer(msg, show_alert=True)
            return

        if action == "reset" and len(parts) >= 3:
            ex = parts[2]
            store.reset_exchange(ex)
            await persist_cb()
            text, kb = _build_exchange_menu(store, ex)
            await query.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
            await query.answer(f"Настройки {ex} сброшены к Global ♻️")
            return

        if action == "save" and len(parts) >= 3:
            target = parts[2]
            await persist_cb()
            await query.answer(f"Изменения для {target} сохранены 💾", show_alert=True)
            return

        if action == "ask" and len(parts) >= 6:
            scope, ex, mk, param = parts[2], parts[3], parts[4], parts[5]
            _pending_input[uid] = (scope, ex, mk, param)
            if scope == "PAIR_INPUT":
                hint = f"Введите пару и мин. размер для <b>{ex}</b> в формате <code>BTCUSDT:500000</code> (или <code>cancel</code>):"
            elif scope == "WEIGHTS_INPUT":
                hint = f"Введите веса Density Score для <b>{ex}</b> в формате <code>size=30,age=25,stability=15</code> (или <code>cancel</code>):"
            else:
                target_lbl = "Global Settings" if scope == "GLOBAL" else (f"{ex} ({mk})" if mk else ex)
                hint = f"Введите новое значение параметра <code>{param}</code> для <b>{target_lbl}</b> (или <code>cancel</code>):"
            await query.message.answer(hint, parse_mode="HTML")
            await query.answer()
            return

    @dp.message(F.text & ~F.text.startswith("/"))
    async def handle_pending_exchange_input(message: types.Message) -> None:
        if not message.from_user or message.from_user.id not in _pending_input:
            return
        uid = message.from_user.id
        scope, ex, mk, param = _pending_input.pop(uid)
        raw = (message.text or "").strip()
        if raw.lower() in ("cancel", "отмена"):
            await message.answer("Отменено.")
            return

        ok = False
        err = ""
        if scope == "GLOBAL":
            ok, err = store.set_global(param, raw)
        elif scope == "EXCHANGE":
            ok, err = store.set_exchange(ex, param, raw)
        elif scope == "MARKET":
            ok, err = store.set_market(ex, mk, param, raw)
        elif scope == "PAIR_INPUT":
            if ":" not in raw:
                ok, err = False, "Используйте формат ПАРА:ЗНАЧЕНИЕ, например BTCUSDT:500000"
            else:
                p_name, p_val = raw.split(":", 1)
                ok, err = store.set_pair(ex, mk or "Futures", p_name.strip(), param, p_val.strip())
        elif scope == "WEIGHTS_INPUT":
            w_dict: Dict[str, Any] = dict(store.resolve(ex).get("score_weights") or {})
            try:
                for chunk in raw.replace(";", ",").split(","):
                    if "=" in chunk:
                        wk, wv = chunk.split("=", 1)
                        w_dict[wk.strip()] = float(wv.strip())
                ok, err = store.set_exchange(ex, "score_weights", w_dict)
            except Exception:
                ok, err = False, "Некорректный формат весов. Пример: size=30,age=25"

        if not ok:
            await message.answer(f"❌ Ошибка валидации: {err}\nОткройте /exchanges чтобы повторить.")
            return

        await persist_cb()
        if scope == "GLOBAL":
            text, kb = _build_global_menu(store)
        else:
            text, kb = _build_exchange_menu(store, ex)
        await message.answer(f"✅ Сохранено!\n\n{text}", parse_mode="HTML", reply_markup=kb)
