"""
Автоматический набор тестов для индивидуальных иерархических настроек бирж
(density_config.py + densities.py).

Запуск в Termux / Python 3.9+:
    python3 test_exchange_settings.py
"""

from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path
from typing import List

from densities import DensityEngine, DensityEvent
from density_config import ExchangeSettingsStore


def _make_book(mid: float, wall_px: float, wall_usd: float, side: str = "BID"):
    """Генерирует валидный стакан с одной реальной асимметричной стенкой (без зеркала ММ)."""
    bids = []
    asks = []
    for i in range(1, 15):
        b_px = round(mid * (1.0 - 0.001 * i), 6)
        a_px = round(mid * (1.0 + 0.001 * i), 6)
        b_qty = 10_000.0 / b_px
        a_qty = 10_000.0 / a_px
        bids.append([str(b_px), str(b_qty)])
        asks.append([str(a_px), str(a_qty)])
    if side == "BID":
        bids.insert(2, [str(wall_px), str(wall_usd / wall_px)])
        bids.sort(key=lambda x: float(x[0]), reverse=True)
    else:
        asks.insert(2, [str(wall_px), str(wall_usd / wall_px)])
        asks.sort(key=lambda x: float(x[0]))
    return bids, asks


def test_exchange_isolation_and_global_non_overwrite() -> None:
    """1) Изменение Binance не влияет на Bybit; изменение Global не перезаписывает Binance."""
    with tempfile.TemporaryDirectory() as td:
        store = ExchangeSettingsStore(store_path=Path(td) / "s.json", auto_load=False)
        store.set_global("confirmation_time_sec", 300)
        store.set_exchange("Binance", "confirmation_time_sec", 180)

        assert store.resolve("Binance")["confirmation_time_sec"] == 180.0
        assert store.resolve("Bybit")["confirmation_time_sec"] == 300.0

        # Изменение Global Settings НЕ должно перезаписать индивидуальное значение Binance
        store.set_global("confirmation_time_sec", 420)
        assert store.resolve("Binance")["confirmation_time_sec"] == 180.0
        assert store.resolve("Bybit")["confirmation_time_sec"] == 420.0
    print("[PASS] test_exchange_isolation_and_global_non_overwrite")


def test_spot_and_futures_independence() -> None:
    """2) Spot и Futures имеют полностью независимые настройки."""
    with tempfile.TemporaryDirectory() as td:
        store = ExchangeSettingsStore(store_path=Path(td) / "s.json", auto_load=False)
        store.set_market("Gate", "Spot", "min_wall_usd", 150_000)
        store.set_market("Gate", "Futures", "min_wall_usd", 600_000)
        store.set_market("Gate", "Spot", "spot_enabled", False)
        store.set_market("Gate", "Futures", "futures_enabled", True)

        sp = store.resolve("Gate", "Spot")
        ft = store.resolve("Gate", "Futures")
        assert sp["min_wall_usd"] == 150_000.0
        assert ft["min_wall_usd"] == 600_000.0
        assert store.is_market_enabled("Gate", "Spot") is False
        assert store.is_market_enabled("Gate", "Futures") is True
    print("[PASS] test_spot_and_futures_independence")


def test_four_level_priority_cascade() -> None:
    """3) Приоритет: Торговая пара > Рынок > Биржа > Глобальные настройки."""
    with tempfile.TemporaryDirectory() as td:
        store = ExchangeSettingsStore(store_path=Path(td) / "s.json", auto_load=False)
        store.set_global("min_wall_usd", 100_000)
        store.set_exchange("Bybit", "min_wall_usd", 250_000)
        store.set_market("Bybit", "Futures", "min_wall_usd", 500_000)
        store.set_pair("Bybit", "Futures", "ARKMUSDT", "min_wall_usd", 120_000)

        assert store.resolve("OKX")["min_wall_usd"] == 100_000.0
        assert store.resolve("Bybit")["min_wall_usd"] == 250_000.0
        assert store.resolve("Bybit", "Futures")["min_wall_usd"] == 500_000.0
        assert store.resolve("Bybit", "Futures", "ARKMUSDT")["min_wall_usd"] == 120_000.0
        # Другая пара на Bybit Futures всё ещё использует уровень Market ($500k)
        assert store.resolve("Bybit", "Futures", "WOOUSDT")["min_wall_usd"] == 500_000.0
    print("[PASS] test_four_level_priority_cascade")


def test_persistence_across_restart() -> None:
    """4) Настройки сохраняются и полностью восстанавливаются после перезапуска (JSON и строки БД)."""
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "exchange_settings.json"
        s1 = ExchangeSettingsStore(store_path=path, auto_load=False)
        s1.set_global("min_density_score", 75)
        s1.set_exchange("Binance", "confirmation_time_sec", 180)
        s1.set_exchange("OKX", "enabled", False)
        s1.set_market("KuCoin", "Spot", "min_wall_usd", 220_000)
        s1.set_pair("Gate", "Futures", "ARKMUSDT", "confirmation_time_sec", 90)
        s1.save_to_file()

        # Симуляция перезапуска: загрузка из файла
        s2 = ExchangeSettingsStore(store_path=path, auto_load=True)
        assert s2.resolve("Bybit")["min_density_score"] == 75.0
        assert s2.resolve("Binance")["confirmation_time_sec"] == 180.0
        assert s2.is_exchange_enabled("OKX") is False
        assert s2.resolve("KuCoin", "Spot")["min_wall_usd"] == 220_000.0
        assert s2.resolve("Gate", "Futures", "ARKMUSDT")["confirmation_time_sec"] == 90.0

        # Проверка экспорта/импорта реляционных строк БД
        raw_rows = s1.export_rows()
        db_dicts = [
            {
                "exchange_id": r[0],
                "market_type": r[1],
                "trading_pair": r[2],
                "filter_type": r[3],
                "parameter_value": r[4],
            }
            for r in raw_rows
        ]
        s3 = ExchangeSettingsStore(store_path=Path(td) / "empty.json", auto_load=False)
        s3.import_rows(db_dicts)
        assert s3.resolve("Binance")["confirmation_time_sec"] == 180.0
        assert s3.resolve("Gate", "Futures", "ARKMUSDT")["confirmation_time_sec"] == 90.0
    print("[PASS] test_persistence_across_restart")


def test_validation_rejects_bad_inputs() -> None:
    """5) Проверка валидации некорректных значений."""
    with tempfile.TemporaryDirectory() as td:
        store = ExchangeSettingsStore(store_path=Path(td) / "s.json", auto_load=False)
        ok, _ = store.set_exchange("Binance", "min_density_score", 150)
        assert not ok
        ok, _ = store.set_exchange("Binance", "confirmation_time_sec", -10)
        assert not ok
        ok, _ = store.set_exchange("Binance", "mode", "InvalidMode")
        assert not ok
    print("[PASS] test_validation_rejects_bad_inputs")


async def test_simultaneous_multi_exchange_scanning() -> None:
    """6) Одновременное сканирование нескольких бирж с разными параметрами (Binance 180с vs Bybit 300с)."""
    events: List[DensityEvent] = []

    async def on_den(ev: DensityEvent) -> None:
        events.append(ev)

    with tempfile.TemporaryDirectory() as td:
        store = ExchangeSettingsStore(store_path=Path(td) / "s.json", auto_load=False)
        store.set_global("confirmation_time_sec", 300)
        store.set_global("min_density_score", 50)
        store.set_global("notify_min_score", 50)
        store.set_exchange("Binance", "confirmation_time_sec", 180)
        store.set_market("Binance", "Futures", "min_wall_usd", 400_000)
        store.set_market("Bybit", "Futures", "min_wall_usd", 400_000)

        eng = DensityEngine(on_density=on_den, settings_store=store)
        t0 = 1_760_000_000.0

        # Симулируем 7 сканов с шагом 60 секунд и реальным ходом цены (>0.4%)
        mids = [1.000, 1.002, 1.005, 1.003, 1.006, 1.004, 1.007]
        for idx, mid in enumerate(mids):
            now = t0 + idx * 60.0
            bids, asks = _make_book(mid=mid, wall_px=0.995, wall_usd=600_000.0, side="BID")
            await eng.process_orderbook("Binance", "Futures", "ARKMUSDT", bids, asks, 5_000_000.0, now_override=now)
            await eng.process_orderbook("Bybit", "Futures", "ARKMUSDT", bids, asks, 5_000_000.0, now_override=now)

            if idx == 3:  # t = +180s -> Binance должен сработать, Bybit (300s) ещё НЕТ!
                bin_evs = [e for e in events if e.exchange == "Binance"]
                byb_evs = [e for e in events if e.exchange == "Bybit"]
                assert len(bin_evs) == 1, f"Expected Binance alert at 180s, got {len(bin_evs)}"
                assert len(byb_evs) == 0, f"Expected 0 Bybit alerts at 180s, got {len(byb_evs)}"

        # К t = +360s Bybit тоже должен сработать со своим порогом 300s
        byb_evs = [e for e in events if e.exchange == "Bybit"]
        assert len(byb_evs) == 1, f"Expected Bybit alert at 300s+, got {len(byb_evs)}"
    print("[PASS] test_simultaneous_multi_exchange_scanning")


def main() -> None:
    test_exchange_isolation_and_global_non_overwrite()
    test_spot_and_futures_independence()
    test_four_level_priority_cascade()
    test_persistence_across_restart()
    test_validation_rejects_bad_inputs()
    asyncio.run(test_simultaneous_multi_exchange_scanning())
    print("\nALL TESTS PASSED SUCCESSFULLY!")


if __name__ == "__main__":
    main()
