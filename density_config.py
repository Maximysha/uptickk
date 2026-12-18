"""
Единая иерархическая система индивидуальных настроек плотностей для каждой биржи.

Приоритет разрешения настроек (от высшего к низшему):
  1. Настройка конкретной торговой пары (exchange_id, market_type, trading_pair)
  2. Настройка конкретного рынка биржи (exchange_id, market_type) — Spot / Futures
  3. Индивидуальная настройка биржи (exchange_id)
  4. Глобальные настройки (Global Settings)

Особенности:
- Настройки одной биржи полностью изолированы и не влияют на другие биржи.
- Изменение Global Settings НЕ перезаписывает индивидуальные переопределения бирж/рынков/пар.
- Автоматическая валидация всех параметров.
- Сериализация в плоские записи (exchange_id, market_type, trading_pair, filter_type, parameter_value)
  для SQLite/PostgreSQL и в JSON-файл для мгновенного восстановления после перезапуска.
"""

from __future__ import annotations

import copy
import json
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_STORE_FILE = Path(__file__).parent / "exchange_settings.json"

# Базовый список бирж проекта (автоматически синхронизируется с densities.ALL_DENSITY_EXCHANGES)
REGISTERED_EXCHANGES: List[str] = [
    "Binance",
    "BinanceAlpha",
    "Bybit",
    "OKX",
    "Bitget",
    "Gate",
    "KuCoin",
    "Aster",
]

VALID_MODES = ("Strict", "Balanced", "Aggressive", "Custom")
VALID_MARKETS = ("Spot", "Futures")

DEFAULT_SCORE_WEIGHTS: Dict[str, float] = {
    "size": 25.0,
    "age": 20.0,
    "stability": 15.0,
    "ratio": 15.0,
    "distance": 10.0,
    "cross_exchange": 8.0,
    "absorption": 7.0,
}

# Глобальные настройки по умолчанию (уровень 4 — Global Settings)
DEFAULT_GLOBAL_SETTINGS: Dict[str, Any] = {
    # Основные настройки
    "enabled": True,
    "spot_enabled": True,
    "futures_enabled": True,
    "allowed_pairs": [],               # пусто = все не-заблокированные пары
    "excluded_coins": [],              # дополнительные исключённые базовые тикеры
    "min_wall_usd": 300_000.0,         # мин. размер плотности в USDT
    "max_dist_pct": 10.0,              # макс. дистанция от текущей цены (%)
    "min_vol24h": 500_000.0,           # мин. 24ч оборот пары
    "min_ratio": 5.0,                  # мин. аномалия к медиане стакана
    "repeat_hours": 3.0,               # антиспам: повтор по монете раз в N часов

    # Подтверждение плотности
    "confirmation_time_sec": 10.0,     # быстрое подтверждение 10 секунд для топ-45 монет
    "min_age_sec": 10.0,               # мин. время существования плотности
    "max_volume_change_pct": 35.0,     # допустимое изменение объёма (%)
    "max_price_move_pct": 0.15,        # допустимое перемещение цены заявки (%)
    "filter_moving_wall": True,        # фильтр Moving Wall
    "filter_spoof_behavior": True,     # фильтр Spoof-like Behavior (зеркало + сетка ММ)
    "filter_flash_wall": True,         # фильтр Flash Wall (резкие короткие стенки)
    "filter_reappearing_wall": True,   # фильтр Reappearing Wall (мигающие стенки)
    "analyze_cancellations": True,     # анализ отмен заявок
    "analyze_executions": True,        # анализ исполнений
    "detect_absorption": True,         # обнаружение поглощения ликвидности (Absorption)
    "cross_exchange_confirm": False,   # требовать/учитывать подтверждение на других биржах

    # Фильтры и оценка (Density Score 0..100)
    "min_density_score": 65.0,         # минимальный Density Score (0..100)
    "buy_enabled": True,               # отдельные настройки BUY (BID)
    "sell_enabled": True,              # отдельные настройки SELL (ASK)
    "buy_min_wall_usd": 0.0,           # 0 = использовать min_wall_usd
    "sell_min_wall_usd": 0.0,          # 0 = использовать min_wall_usd
    "buy_min_score": 0.0,              # 0 = использовать min_density_score
    "sell_min_score": 0.0,             # 0 = использовать min_density_score
    "mode": "Balanced",                # Strict | Balanced | Aggressive | Custom
    "score_weights": dict(DEFAULT_SCORE_WEIGHTS),

    # Уведомления
    "notify_enabled": True,            # вкл/выкл уведомления
    "notify_confirmed_only": True,     # отправлять только подтверждённые плотности
    "notify_observing": False,         # предварительные уведомления OBSERVING
    "notify_min_score": 65.0,          # мин. Density Score для уведомления
    "notify_buy": True,                # уведомления для BUY (BID)
    "notify_sell": True,               # уведомления для SELL (ASK)
}

# Стартовые рыночные пороги по биржам (сохраняют совместимость с текущим поведением сканера)
INITIAL_MARKET_OVERRIDES: Dict[Tuple[str, str], Dict[str, Any]] = {
    ("Binance", "Futures"): {"min_wall_usd": 900_000.0},
    ("Binance", "Spot"): {"min_wall_usd": 500_000.0},
    ("Bybit", "Futures"): {"min_wall_usd": 900_000.0},
    ("Bybit", "Spot"): {"min_wall_usd": 500_000.0},
    ("OKX", "Futures"): {"min_wall_usd": 900_000.0},
    ("OKX", "Spot"): {"min_wall_usd": 500_000.0},
    ("BinanceAlpha", "Spot"): {"min_wall_usd": 300_000.0},
    ("BinanceAlpha", "Futures"): {"futures_enabled": False},
    ("Bitget", "Futures"): {"min_wall_usd": 300_000.0},
    ("Bitget", "Spot"): {"min_wall_usd": 300_000.0},
    ("Gate", "Futures"): {"min_wall_usd": 300_000.0},
    ("Gate", "Spot"): {"min_wall_usd": 300_000.0},
    ("KuCoin", "Futures"): {"min_wall_usd": 300_000.0},
    ("KuCoin", "Spot"): {"min_wall_usd": 300_000.0},
    ("Aster", "Futures"): {"min_wall_usd": 300_000.0},
    ("Aster", "Spot"): {"min_wall_usd": 300_000.0},
}

# Пресеты режимов Strict / Balanced / Aggressive
MODE_PRESETS: Dict[str, Dict[str, Any]] = {
    "Strict": {
        "mode": "Strict",
        "confirmation_time_sec": 10.0,
        "min_age_sec": 10.0,
        "max_volume_change_pct": 20.0,
        "min_density_score": 80.0,
        "notify_min_score": 80.0,
        "filter_moving_wall": True,
        "filter_spoof_behavior": True,
        "filter_flash_wall": True,
        "filter_reappearing_wall": True,
        "analyze_cancellations": True,
        "analyze_executions": True,
        "detect_absorption": True,
        "notify_confirmed_only": True,
        "notify_observing": False,
    },
    "Balanced": {
        "mode": "Balanced",
        "confirmation_time_sec": 10.0,
        "min_age_sec": 10.0,
        "max_volume_change_pct": 35.0,
        "min_density_score": 65.0,
        "notify_min_score": 65.0,
        "filter_moving_wall": True,
        "filter_spoof_behavior": True,
        "filter_flash_wall": True,
        "filter_reappearing_wall": True,
        "analyze_cancellations": True,
        "analyze_executions": True,
        "detect_absorption": True,
        "notify_confirmed_only": True,
        "notify_observing": False,
    },
    "Aggressive": {
        "mode": "Aggressive",
        "confirmation_time_sec": 120.0,
        "min_age_sec": 120.0,
        "max_volume_change_pct": 50.0,
        "min_density_score": 50.0,
        "notify_min_score": 50.0,
        "filter_moving_wall": False,
        "filter_spoof_behavior": True,
        "filter_flash_wall": True,
        "filter_reappearing_wall": False,
        "analyze_cancellations": True,
        "analyze_executions": True,
        "detect_absorption": True,
        "notify_confirmed_only": False,
        "notify_observing": True,
    },
}

# Группировка параметров по filter_type (для реляционного хранения)
PARAM_FILTER_TYPES: Dict[str, str] = {
    "enabled": "basic",
    "spot_enabled": "basic",
    "futures_enabled": "basic",
    "allowed_pairs": "basic",
    "excluded_coins": "basic",
    "min_wall_usd": "basic",
    "max_dist_pct": "basic",
    "min_vol24h": "basic",
    "min_ratio": "basic",
    "repeat_hours": "basic",
    "confirmation_time_sec": "confirmation",
    "min_age_sec": "confirmation",
    "max_volume_change_pct": "confirmation",
    "max_price_move_pct": "confirmation",
    "filter_moving_wall": "filters",
    "filter_spoof_behavior": "filters",
    "filter_flash_wall": "filters",
    "filter_reappearing_wall": "filters",
    "analyze_cancellations": "filters",
    "analyze_executions": "filters",
    "detect_absorption": "filters",
    "cross_exchange_confirm": "filters",
    "min_density_score": "scoring",
    "buy_enabled": "side",
    "sell_enabled": "side",
    "buy_min_wall_usd": "side",
    "sell_min_wall_usd": "side",
    "buy_min_score": "side",
    "sell_min_score": "side",
    "mode": "scoring",
    "score_weights": "scoring",
    "notify_enabled": "notifications",
    "notify_confirmed_only": "notifications",
    "notify_observing": "notifications",
    "notify_min_score": "notifications",
    "notify_buy": "notifications",
    "notify_sell": "notifications",
}


def normalize_market_type(market_type: str) -> str:
    s = str(market_type or "").strip().lower()
    if s in ("spot", "s"):
        return "Spot"
    if s in ("futures", "future", "perp", "swap", "linear", "f"):
        return "Futures"
    return ""


def normalize_pair(pair: str) -> str:
    s = re.sub(r"[^A-Z0-9]", "", str(pair or "").upper().strip())
    return s


def validate_parameter(name: str, value: Any) -> Tuple[bool, Any, str]:
    """
    Проверяет корректность значения параметра.
    Возвращает (ok, normalized_value, error_message).
    """
    if name not in DEFAULT_GLOBAL_SETTINGS:
        return False, None, f"Неизвестный параметр: {name}"

    default_val = DEFAULT_GLOBAL_SETTINGS[name]

    if isinstance(default_val, bool):
        if isinstance(value, bool):
            return True, value, ""
        s = str(value).strip().lower()
        if s in ("1", "true", "yes", "on", "да", "вкл"):
            return True, True, ""
        if s in ("0", "false", "no", "off", "нет", "выкл"):
            return True, False, ""
        return False, None, f"Ожидается boolean (on/off) для {name}"

    if name == "mode":
        s = str(value or "").strip().capitalize()
        if s in VALID_MODES:
            return True, s, ""
        return False, None, f"Режим должен быть одним из: {', '.join(VALID_MODES)}"

    if name in ("allowed_pairs", "excluded_coins"):
        if isinstance(value, str):
            raw_list = [x.strip() for x in re.split(r"[,;\s]+", value) if x.strip()]
        elif isinstance(value, list):
            raw_list = [str(x).strip() for x in value if str(x).strip()]
        else:
            return False, None, f"Ожидается список тикеров для {name}"
        cleaned = list(dict.fromkeys(normalize_pair(x) for x in raw_list if normalize_pair(x)))
        return True, cleaned, ""

    if name == "score_weights":
        if not isinstance(value, dict):
            return False, None, "score_weights должен быть словарём"
        out_w = dict(DEFAULT_SCORE_WEIGHTS)
        for wk, wv in value.items():
            if wk not in DEFAULT_SCORE_WEIGHTS:
                continue
            try:
                num = float(wv)
            except (TypeError, ValueError):
                return False, None, f"Некорректный вес {wk}"
            if num < 0.0 or num > 100.0:
                return False, None, f"Вес {wk} должен быть в диапазоне 0..100"
            out_w[wk] = round(num, 2)
        if sum(out_w.values()) <= 0.0:
            return False, None, "Сумма весов Density Score должна быть > 0"
        return True, out_w, ""

    # Числовые параметры
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False, None, f"Ожидается число для {name}"

    bounds: Dict[str, Tuple[float, float]] = {
        "min_wall_usd": (5_000.0, 100_000_000.0),
        "buy_min_wall_usd": (0.0, 100_000_000.0),
        "sell_min_wall_usd": (0.0, 100_000_000.0),
        "max_dist_pct": (0.05, 50.0),
        "min_vol24h": (0.0, 10_000_000_000.0),
        "min_ratio": (1.5, 100.0),
        "repeat_hours": (0.1, 48.0),
        "confirmation_time_sec": (0.0, 3600.0),
        "min_age_sec": (0.0, 3600.0),
        "max_volume_change_pct": (1.0, 100.0),
        "max_price_move_pct": (0.0, 10.0),
        "min_density_score": (0.0, 100.0),
        "buy_min_score": (0.0, 100.0),
        "sell_min_score": (0.0, 100.0),
        "notify_min_score": (0.0, 100.0),
    }
    lo, hi = bounds.get(name, (0.0, 1e12))
    if num < lo or num > hi:
        return False, None, f"{name} должен быть в диапазоне {lo:g} .. {hi:g}"
    return True, round(num, 4), ""


class ExchangeSettingsStore:
    """
    Централизованное хранилище настроек с 4 уровнями приоритета:
      1) Pair:     pairs[exchange][market][pair]
      2) Market:   markets[exchange][market]
      3) Exchange: exchanges[exchange]
      4) Global:   global_settings

    Гарантирует:
    - Полную изоляцию между биржами (изменение Binance не влияет на Bybit).
    - Независимость Spot и Futures.
    - Обновление Global Settings не перезаписывает индивидуальные переопределения.
    - Сохранение и восстановление после перезапуска.
    """

    def __init__(
        self,
        exchanges: Optional[List[str]] = None,
        store_path: Optional[Path] = None,
        auto_load: bool = True,
    ) -> None:
        self.exchanges_list: List[str] = list(exchanges or REGISTERED_EXCHANGES)
        self.store_path: Path = Path(store_path) if store_path is not None else DEFAULT_STORE_FILE
        self.global_settings: Dict[str, Any] = copy.deepcopy(DEFAULT_GLOBAL_SETTINGS)
        # exchange_id -> {param: value}
        self.exchange_overrides: Dict[str, Dict[str, Any]] = {}
        # exchange_id -> market_type -> {param: value}
        self.market_overrides: Dict[str, Dict[str, Dict[str, Any]]] = {}
        # exchange_id -> market_type -> pair -> {param: value}
        self.pair_overrides: Dict[str, Dict[str, Dict[str, Dict[str, Any]]]] = {}

        # Заполняем стартовые рыночные пороги (Binance $900k/$500k, Gate $300k и т.д.)
        self._apply_initial_market_defaults()
        if auto_load and self.store_path.is_file():
            self.load_from_file()

    def _apply_initial_market_defaults(self) -> None:
        for (ex, mk), vals in INITIAL_MARKET_OVERRIDES.items():
            if ex in self.exchanges_list:
                self.market_overrides.setdefault(ex, {}).setdefault(mk, {}).update(copy.deepcopy(vals))

    def register_exchange(self, exchange_id: str) -> None:
        ex = str(exchange_id or "").strip()
        if ex and ex not in self.exchanges_list:
            self.exchanges_list.append(ex)

    def get_exchanges(self) -> List[str]:
        return list(self.exchanges_list)

    # ---- Управление настройками по уровням ----

    def set_global(self, param: str, value: Any) -> Tuple[bool, str]:
        """Обновляет глобальный параметр, НЕ затрагивая индивидуальные переопределения бирж."""
        ok, clean, err = validate_parameter(param, value)
        if not ok:
            return False, err
        self.global_settings[param] = clean
        if param == "confirmation_time_sec":
            self.global_settings["min_age_sec"] = clean
        return True, "OK"

    def set_exchange(self, exchange_id: str, param: str, value: Any) -> Tuple[bool, str]:
        if exchange_id not in self.exchanges_list:
            self.register_exchange(exchange_id)
        ok, clean, err = validate_parameter(param, value)
        if not ok:
            return False, err
        ex_map = self.exchange_overrides.setdefault(exchange_id, {})
        ex_map[param] = clean
        if param == "confirmation_time_sec":
            ex_map["min_age_sec"] = clean
        if param != "mode" and param not in ("enabled", "spot_enabled", "futures_enabled"):
            # Если пользователь вручную меняет фильтры/пороги, помечаем режим как Custom если был пресет
            pass
        return True, "OK"

    def set_market(self, exchange_id: str, market_type: str, param: str, value: Any) -> Tuple[bool, str]:
        mk = normalize_market_type(market_type)
        if not mk:
            return False, f"Некорректный рынок: {market_type} (Spot или Futures)"
        if exchange_id not in self.exchanges_list:
            self.register_exchange(exchange_id)
        ok, clean, err = validate_parameter(param, value)
        if not ok:
            return False, err
        mk_map = self.market_overrides.setdefault(exchange_id, {}).setdefault(mk, {})
        mk_map[param] = clean
        if param == "confirmation_time_sec":
            mk_map["min_age_sec"] = clean
        return True, "OK"

    def set_pair(
        self, exchange_id: str, market_type: str, trading_pair: str, param: str, value: Any
    ) -> Tuple[bool, str]:
        mk = normalize_market_type(market_type)
        if not mk:
            return False, f"Некорректный рынок: {market_type}"
        pair = normalize_pair(trading_pair)
        if not pair:
            return False, "Некорректная торговая пара"
        if exchange_id not in self.exchanges_list:
            self.register_exchange(exchange_id)
        ok, clean, err = validate_parameter(param, value)
        if not ok:
            return False, err
        p_map = self.pair_overrides.setdefault(exchange_id, {}).setdefault(mk, {}).setdefault(pair, {})
        p_map[param] = clean
        if param == "confirmation_time_sec":
            p_map["min_age_sec"] = clean
        return True, "OK"

    def apply_mode_preset(self, exchange_id: str, mode_name: str) -> Tuple[bool, str]:
        mode = str(mode_name or "").strip().capitalize()
        if mode not in VALID_MODES:
            return False, f"Режим должен быть одним из: {', '.join(VALID_MODES)}"
        if mode == "Custom":
            return self.set_exchange(exchange_id, "mode", "Custom")
        preset = MODE_PRESETS[mode]
        ex_map = self.exchange_overrides.setdefault(exchange_id, {})
        for k, v in preset.items():
            ex_map[k] = copy.deepcopy(v)
        return True, f"Применён режим {mode} для {exchange_id}"

    def reset_exchange(self, exchange_id: str) -> None:
        """Сбрасывает индивидуальные настройки ТОЛЬКО выбранной биржи к глобальным."""
        self.exchange_overrides.pop(exchange_id, None)
        self.market_overrides.pop(exchange_id, None)
        self.pair_overrides.pop(exchange_id, None)
        for (ex, mk), vals in INITIAL_MARKET_OVERRIDES.items():
            if ex == exchange_id:
                self.market_overrides.setdefault(ex, {}).setdefault(mk, {}).update(copy.deepcopy(vals))

    # ---- Разрешение иерархии (Pair > Market > Exchange > Global) ----

    def resolve(
        self,
        exchange_id: str,
        market_type: str = "",
        trading_pair: str = "",
    ) -> Dict[str, Any]:
        """
        Вычисляет итоговые настройки для (exchange_id, market_type, trading_pair)
        строго по приоритету:
          1. Pair override
          2. Market override
          3. Exchange override
          4. Global Settings
        """
        eff = copy.deepcopy(self.global_settings)

        # Уровень 3: Индивидуальные настройки биржи
        ex_ov = self.exchange_overrides.get(exchange_id)
        if ex_ov:
            for k, v in ex_ov.items():
                if v is not None:
                    eff[k] = copy.deepcopy(v)

        # Уровень 2: Индивидуальные настройки рынка биржи (Spot / Futures)
        mk = normalize_market_type(market_type)
        if mk:
            mk_ov = (self.market_overrides.get(exchange_id) or {}).get(mk)
            if mk_ov:
                for k, v in mk_ov.items():
                    if v is not None:
                        eff[k] = copy.deepcopy(v)

        # Уровень 1: Индивидуальные настройки торговой пары
        pair = normalize_pair(trading_pair)
        if mk and pair:
            p_ov = ((self.pair_overrides.get(exchange_id) or {}).get(mk) or {}).get(pair)
            if p_ov:
                for k, v in p_ov.items():
                    if v is not None:
                        eff[k] = copy.deepcopy(v)

        return eff

    def is_exchange_enabled(self, exchange_id: str) -> bool:
        return bool(self.resolve(exchange_id).get("enabled", True))

    def is_market_enabled(self, exchange_id: str, market_type: str) -> bool:
        eff = self.resolve(exchange_id, market_type)
        if not eff.get("enabled", True):
            return False
        mk = normalize_market_type(market_type)
        if mk == "Spot":
            return bool(eff.get("spot_enabled", True))
        if mk == "Futures":
            return bool(eff.get("futures_enabled", True))
        return True

    # ---- Сериализация в плоские строки БД и JSON ----

    def export_rows(self) -> List[Tuple[str, str, str, str, str]]:
        """
        Экспортирует все настройки в формат таблицы БД:
        (exchange_id, market_type, trading_pair, filter_type, parameter_value_json)
        где exchange_id='GLOBAL' для глобальных настроек.
        """
        rows: List[Tuple[str, str, str, str, str]] = []

        def _pack(ex: str, mk: str, pair: str, params: Dict[str, Any]) -> None:
            for k, v in params.items():
                ftype = PARAM_FILTER_TYPES.get(k, "basic")
                rows.append((ex, mk, pair, f"{ftype}:{k}", json.dumps(v, ensure_ascii=False)))

        _pack("GLOBAL", "", "", self.global_settings)
        for ex, ov in self.exchange_overrides.items():
            _pack(ex, "", "", ov)
        for ex, mk_dict in self.market_overrides.items():
            for mk, ov in mk_dict.items():
                _pack(ex, mk, "", ov)
        for ex, mk_dict in self.pair_overrides.items():
            for mk, pair_dict in mk_dict.items():
                for pair, ov in pair_dict.items():
                    _pack(ex, mk, pair, ov)
        return rows

    def import_rows(self, rows: List[Dict[str, Any]]) -> None:
        """Восстанавливает состояние хранилища из строк БД."""
        if not rows:
            return
        self.global_settings = copy.deepcopy(DEFAULT_GLOBAL_SETTINGS)
        self.exchange_overrides = {}
        self.market_overrides = {}
        self.pair_overrides = {}
        for r in rows:
            ex = str(r.get("exchange_id") or "")
            mk = str(r.get("market_type") or "")
            pair = str(r.get("trading_pair") or "")
            ft = str(r.get("filter_type") or "")
            raw_val = r.get("parameter_value")
            param = ft.split(":", 1)[1] if ":" in ft else ft
            try:
                val = json.loads(raw_val) if isinstance(raw_val, str) else raw_val
            except Exception:
                val = raw_val
            if ex == "GLOBAL":
                self.set_global(param, val)
            elif ex and mk and pair:
                self.set_pair(ex, mk, pair, param, val)
            elif ex and mk:
                self.set_market(ex, mk, param, val)
            elif ex:
                self.set_exchange(ex, param, val)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "exchanges_list": list(self.exchanges_list),
            "global_settings": copy.deepcopy(self.global_settings),
            "exchange_overrides": copy.deepcopy(self.exchange_overrides),
            "market_overrides": copy.deepcopy(self.market_overrides),
            "pair_overrides": copy.deepcopy(self.pair_overrides),
        }

    def load_from_dict(self, data: Dict[str, Any]) -> None:
        if not isinstance(data, dict):
            return
        for ex in data.get("exchanges_list") or []:
            self.register_exchange(str(ex))
        g = data.get("global_settings")
        if isinstance(g, dict):
            for k, v in g.items():
                self.set_global(k, v)
        ex_ov = data.get("exchange_overrides")
        if isinstance(ex_ov, dict):
            self.exchange_overrides = {}
            for ex, params in ex_ov.items():
                if isinstance(params, dict):
                    for k, v in params.items():
                        self.set_exchange(ex, k, v)
        mk_ov = data.get("market_overrides")
        if isinstance(mk_ov, dict):
            self.market_overrides = {}
            for ex, mk_map in mk_ov.items():
                if isinstance(mk_map, dict):
                    for mk, params in mk_map.items():
                        if isinstance(params, dict):
                            for k, v in params.items():
                                self.set_market(ex, mk, k, v)
        p_ov = data.get("pair_overrides")
        if isinstance(p_ov, dict):
            self.pair_overrides = {}
            for ex, mk_map in p_ov.items():
                if isinstance(mk_map, dict):
                    for mk, pair_map in mk_map.items():
                        if isinstance(pair_map, dict):
                            for pair, params in pair_map.items():
                                if isinstance(params, dict):
                                    for k, v in params.items():
                                        self.set_pair(ex, mk, pair, k, v)

    def save_to_file(self) -> None:
        tmp = Path(f"{self.store_path}.tmp")
        tmp.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.store_path)

    def load_from_file(self) -> bool:
        if not self.store_path.is_file():
            return False
        try:
            data = json.loads(self.store_path.read_text(encoding="utf-8"))
            self.load_from_dict(data)
            return True
        except Exception:
            return False
