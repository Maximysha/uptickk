"""
Самостоятельный веб-скринер живых графиков с правой панелью Coin Library
и всплывающими уведомлениями об аптиках и роботах.

Особенности:
- Полностью отдельный файл (не меняет uptick_detector.py).
- Почти нулевая нагрузка на Samsung J7 (вся отрисовка свечей и WS-потоки работают
  напрямую в браузере ПК/телефона через TradingView Lightweight Charts).
- Читает свежие сигналы из локальной базы ~/uptick-bot/uptick_bot.db (в режиме read-only)
  и показывает всплывающие уведомления поверх графика.
"""

import os
import sqlite3
from datetime import datetime, timezone
from typing import Any, Dict, List

import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

UPTICK_DB_PATH = os.getenv(
    "UPTICK_DB_PATH",
    os.path.expanduser("~/uptick-bot/uptick_bot.db"),
)

app = FastAPI(title="Scalp Chart Screener")

SCREENER_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
    <title>SCALP SCREENER · Live Chart & Coin Library</title>
    <script src="https://unpkg.com/lightweight-charts@4.2.1/dist/lightweight-charts.standalone.production.js"></script>
    <style>
        :root {
            --bg: #080c12;
            --panel: #0e141d;
            --panel-2: #141c28;
            --hover: #1a2434;
            --text: #eaf0f8;
            --muted: #7f8ca3;
            --border: rgba(255, 255, 255, 0.08);
            --long: #16c784;
            --short: #ea3943;
            --accent: #3b82f6;
            --gold: #f5b942;
            --purple: #8b5cf6;
        }
        * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
        html, body {
            margin: 0; padding: 0; height: 100%; width: 100%;
            background: var(--bg); color: var(--text);
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
            font-size: 13px; overflow: hidden;
        }
        .app-shell {
            display: flex; flex-direction: column; height: 100vh; height: 100dvh; width: 100%;
        }

        /* ==================== ВЕРХНЯЯ ПАНЕЛЬ ==================== */
        .topbar {
            height: 46px; min-height: 46px;
            background: var(--panel); border-bottom: 1px solid var(--border);
            display: flex; align-items: center; justify-content: space-between;
            padding: 0 12px; gap: 10px; z-index: 20;
        }
        .brand-wrap { display: flex; align-items: center; gap: 8px; flex-shrink: 0; }
        .brand {
            font-weight: 800; font-size: 14px; letter-spacing: 0.3px;
            display: flex; align-items: center; gap: 6px;
        }
        .online-badge {
            font-size: 10px; font-weight: 800; padding: 2px 7px; border-radius: 6px;
            background: rgba(22, 199, 132, 0.16); color: var(--long);
            border: 1px solid rgba(22, 199, 132, 0.35);
            display: inline-flex; align-items: center; gap: 4px;
        }
        .online-dot { width: 6px; height: 6px; border-radius: 50%; background: var(--long); }

        .controls-strip {
            display: flex; align-items: center; gap: 7px; overflow-x: auto; scrollbar-width: none;
        }
        .controls-strip::-webkit-scrollbar { display: none; }

        .tf-group {
            display: inline-flex; background: var(--bg); border: 1px solid var(--border);
            border-radius: 8px; padding: 2px;
        }
        .tf-btn {
            border: none; background: transparent; color: var(--muted);
            padding: 4px 9px; border-radius: 6px; font-size: 11px; font-weight: 700;
            cursor: pointer; transition: 0.15s;
        }
        .tf-btn.active { background: var(--accent); color: #fff; }

        .ex-select {
            background: var(--panel-2); color: var(--text); border: 1px solid var(--border);
            border-radius: 8px; padding: 5px 9px; font-size: 11px; font-weight: 700; outline: none;
            cursor: pointer;
        }

        .top-btn {
            border: 1px solid var(--border); background: var(--panel-2); color: var(--text);
            padding: 5px 10px; border-radius: 8px; font-size: 11px; font-weight: 700;
            cursor: pointer; display: inline-flex; align-items: center; gap: 5px; white-space: nowrap;
        }
        .top-btn:hover { background: var(--hover); }
        .top-btn.on { border-color: rgba(22, 199, 132, 0.5); background: rgba(22, 199, 132, 0.14); color: var(--long); }
        .top-btn.muted { border-color: rgba(234, 57, 67, 0.5); background: rgba(234, 57, 67, 0.14); color: var(--short); }

        /* ==================== РАБОЧАЯ ОБЛАСТЬ (ГРАФИК + COIN LIBRARY СПРАВА) ==================== */
        .workspace {
            flex: 1; display: flex; min-height: 0; overflow: hidden; position: relative;
        }

        .chart-stage {
            flex: 1; display: flex; flex-direction: column; min-width: 0; min-height: 0;
            background: var(--bg); position: relative;
        }
        .chart-hud {
            position: absolute; top: 10px; left: 12px; z-index: 10;
            display: flex; flex-wrap: wrap; align-items: center; gap: 8px;
            pointer-events: none;
        }
        .hud-card {
            background: rgba(14, 20, 29, 0.88); backdrop-filter: blur(6px);
            border: 1px solid var(--border); border-radius: 9px;
            padding: 5px 10px; display: flex; align-items: center; gap: 9px;
            pointer-events: auto;
        }
        .hud-sym { font-size: 15px; font-weight: 800; letter-spacing: 0.2px; }
        .hud-ex {
            font-size: 10px; font-weight: 800; padding: 2px 6px; border-radius: 5px;
            background: rgba(59, 130, 246, 0.2); color: #93c5fd;
        }
        .hud-price { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 14px; font-weight: 800; }
        .hud-chg { font-size: 11px; font-weight: 800; }
        .hud-chg.up { color: var(--long); }
        .hud-chg.dn { color: var(--short); }
        .hud-vol { font-size: 11px; color: var(--muted); }
        .hud-open-tiger {
            border: 1px solid rgba(245, 185, 66, 0.45); background: rgba(245, 185, 66, 0.14);
            color: var(--gold); padding: 4px 8px; border-radius: 7px; font-size: 11px;
            font-weight: 700; cursor: pointer;
        }
        #chart-container {
            width: 100%; height: 100%; flex: 1;
            will-change: transform; transform: translateZ(0);
        }
        .chart-loader {
            position: absolute; inset: 0; display: none; align-items: center; justify-content: center;
            background: rgba(8, 12, 18, 0.55); z-index: 8; font-weight: 700; color: var(--muted);
        }
        .chart-loader.show { display: flex; }

        /* ==================== ПРАВАЯ ПАНЕЛЬ: COIN LIBRARY ==================== */
        .library-sidebar {
            width: 320px; min-width: 285px; max-width: 350px;
            background: var(--panel); border-left: 1px solid var(--border);
            display: flex; flex-direction: column; min-height: 0; z-index: 15;
        }
        .lib-header {
            padding: 9px 10px 7px; border-bottom: 1px solid var(--border);
            display: flex; flex-direction: column; gap: 7px;
        }
        .lib-title-row {
            display: flex; align-items: center; justify-content: space-between;
        }
        .lib-title { font-size: 12px; font-weight: 800; letter-spacing: 0.4px; text-transform: uppercase; }
        .lib-count { font-size: 11px; color: var(--muted); font-weight: 700; }

        .lib-market-tabs {
            display: grid; grid-template-columns: 1fr 1fr; gap: 4px;
            background: var(--bg); padding: 3px; border-radius: 8px; border: 1px solid var(--border);
        }
        .mkt-tab {
            border: none; background: transparent; color: var(--muted);
            padding: 5px; border-radius: 6px; font-size: 11px; font-weight: 800; cursor: pointer;
        }
        .mkt-tab.active { background: var(--panel-2); color: var(--text); border: 1px solid var(--border); }

        .lib-search-row { display: flex; gap: 5px; }
        .lib-search {
            flex: 1; background: var(--bg); color: var(--text); border: 1px solid var(--border);
            border-radius: 8px; padding: 6px 9px; font-size: 12px; outline: none;
        }
        .lib-search:focus { border-color: var(--accent); }
        .lib-sort {
            background: var(--bg); color: var(--text); border: 1px solid var(--border);
            border-radius: 8px; padding: 5px 6px; font-size: 11px; font-weight: 700; outline: none; cursor: pointer;
        }

        .lib-list {
            flex: 1; overflow-y: auto; padding: 4px;
        }
        .lib-list::-webkit-scrollbar { width: 5px; }
        .lib-list::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.12); border-radius: 4px; }

        .coin-item {
            display: flex; align-items: center; justify-content: space-between;
            padding: 7px 9px; border-radius: 8px; cursor: pointer;
            border: 1px solid transparent; margin-bottom: 2px; transition: 0.12s;
        }
        .coin-item:hover { background: var(--hover); }
        .coin-item.active {
            background: rgba(59, 130, 246, 0.16); border-color: rgba(59, 130, 246, 0.45);
        }
        .coin-left { display: flex; flex-direction: column; gap: 2px; min-width: 0; }
        .coin-sym-row { display: flex; align-items: center; gap: 5px; }
        .coin-sym { font-weight: 800; font-size: 13px; color: var(--text); }
        .coin-sig-dot {
            font-size: 9px; font-weight: 800; padding: 1px 5px; border-radius: 4px;
            background: rgba(22, 199, 132, 0.2); color: var(--long);
        }
        .coin-sig-dot.rob { background: rgba(139, 92, 246, 0.22); color: #c4b5fd; }
        .coin-vol { font-size: 10px; color: var(--muted); }

        .coin-right { text-align: right; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
        .coin-px { font-size: 12px; font-weight: 700; color: var(--text); }
        .coin-pct { font-size: 11px; font-weight: 800; }
        .coin-pct.up { color: var(--long); }
        .coin-pct.dn { color: var(--short); }

        /* ==================== ВСПЛЫВАЮЩИЕ ОКНА АЛЕРТОВ (TOAST STACK) ==================== */
        .alerts-overlay {
            position: fixed; bottom: 14px; right: 334px;
            display: flex; flex-direction: column; gap: 8px;
            width: 310px; max-width: calc(100vw - 24px);
            z-index: 50; pointer-events: none;
        }
        .alert-toast {
            pointer-events: auto;
            background: rgba(15, 22, 33, 0.96); backdrop-filter: blur(10px);
            border: 1px solid var(--border); border-left: 4px solid var(--long);
            border-radius: 11px; padding: 10px 12px;
            box-shadow: 0 10px 28px rgba(0, 0, 0, 0.6);
            cursor: pointer; animation: slideInToast 0.22s ease-out;
        }
        .alert-toast.short { border-left-color: var(--short); }
        .alert-toast.robot { border-left-color: var(--purple); }
        @keyframes slideInToast {
            from { opacity: 0; transform: translateY(14px) scale(0.97); }
            to { opacity: 1; transform: translateY(0) scale(1); }
        }
        .at-top {
            display: flex; align-items: center; justify-content: space-between; gap: 6px;
            margin-bottom: 4px;
        }
        .at-badge { font-size: 11px; font-weight: 800; display: flex; align-items: center; gap: 5px; }
        .at-badge.long { color: var(--long); }
        .at-badge.short { color: var(--short); }
        .at-badge.robot { color: #c4b5fd; }
        .at-close {
            border: none; background: transparent; color: var(--muted);
            font-size: 14px; cursor: pointer; padding: 0 2px; line-height: 1;
        }
        .at-body { font-size: 12px; color: var(--text); font-weight: 700; }
        .at-sub { font-size: 11px; color: var(--muted); margin-top: 2px; }

        /* ==================== МОДАЛКА ЖУРНАЛА ==================== */
        .drawer-bg {
            position: fixed; inset: 0; background: rgba(0, 0, 0, 0.68);
            display: none; align-items: center; justify-content: center;
            padding: 14px; z-index: 80;
        }
        .drawer-bg.open { display: flex; }
        .drawer {
            width: 100%; max-width: 500px; max-height: 85vh;
            background: var(--panel); border: 1px solid var(--border);
            border-radius: 14px; display: flex; flex-direction: column; overflow: hidden;
        }
        .drawer-head {
            padding: 12px 14px; border-bottom: 1px solid var(--border);
            display: flex; align-items: center; justify-content: space-between;
            font-weight: 800; font-size: 14px;
        }
        .drawer-tabs {
            display: grid; grid-template-columns: 1fr 1fr; gap: 6px;
            padding: 8px 14px; background: var(--bg); border-bottom: 1px solid var(--border);
        }
        .d-tab {
            border: 1px solid var(--border); background: var(--panel); color: var(--muted);
            padding: 6px; border-radius: 8px; font-size: 12px; font-weight: 700; cursor: pointer;
        }
        .d-tab.active { background: var(--accent); color: #fff; border-color: var(--accent); }
        .drawer-body { padding: 12px 14px; overflow-y: auto; flex: 1; }
        .d-panel { display: none; }
        .d-panel.active { display: block; }
        .hist-card {
            background: var(--panel-2); border: 1px solid var(--border); border-left: 3px solid var(--long);
            border-radius: 9px; padding: 8px 10px; margin-bottom: 6px; cursor: pointer;
            display: flex; justify-content: space-between; align-items: center; gap: 8px;
        }
        .hist-card.short { border-left-color: var(--short); }

        /* ==================== АДАПТИВ ПОД ТЕЛЕФОН ==================== */
        @media (max-width: 768px) {
            .workspace { flex-direction: column; }
            .chart-stage { height: 55%; flex: none; }
            .library-sidebar {
                width: 100%; max-width: 100%; min-width: 0;
                height: 45%; flex: 1; border-left: none; border-top: 1px solid var(--border);
            }
            .alerts-overlay {
                top: 52px; bottom: auto; right: 8px; left: 8px; width: auto; max-width: none;
            }
            .hud-vol { display: none; }
        }
    </style>
</head>
<body>
<div class="app-shell">
    <!-- ВЕРХНЯЯ ПАНЕЛЬ -->
    <header class="topbar">
        <div class="brand-wrap">
            <div class="brand">📈 SCALP SCREENER</div>
            <span class="online-badge"><span class="online-dot"></span>ONLINE</span>
        </div>

        <div class="controls-strip">
            <span class="top-btn on" style="cursor:default">🟡 BINANCE</span>

            <div class="tf-group">
                <button class="tf-btn" data-tf="1s" onclick="changeTimeframe('1s')">1s</button>
                <button class="tf-btn active" data-tf="1m" onclick="changeTimeframe('1m')">1m</button>
                <button class="tf-btn" data-tf="5m" onclick="changeTimeframe('5m')">5m</button>
                <button class="tf-btn" data-tf="15m" onclick="changeTimeframe('15m')">15m</button>
                <button class="tf-btn" data-tf="1h" onclick="changeTimeframe('1h')">1h</button>
            </div>

            <button id="mute-btn" class="top-btn on" onclick="toggleMute()">🔊 Звук</button>
            <button id="tiger-btn" class="top-btn" onclick="connectTiger()">🐯 Tiger</button>
            <button class="top-btn" onclick="openDrawer('alerts')">🔔 <span id="alerts-badge">0</span></button>
        </div>
    </header>

    <!-- РАБОЧАЯ ЗОНА: ГРАФИК НА ВЕСЬ ЭКРАН + БИБЛИОТЕКА МОНЕТ СПРАВА -->
    <main class="workspace">
        <section class="chart-stage">
            <div class="chart-hud">
                <div class="hud-card">
                    <span class="hud-sym" id="hud-symbol">BTCUSDT</span>
                    <span class="hud-ex" id="hud-exchange">Binance · FUTURES</span>
                    <span class="hud-price" id="hud-price">—</span>
                    <span class="hud-chg up" id="hud-change">0.00%</span>
                    <span class="hud-vol" id="hud-vol">24h: —</span>
                    <button class="hud-open-tiger" onclick="openInTiger(currentSymbol)">Tiger.Trade ↗</button>
                </div>
            </div>
            <div class="chart-loader" id="chart-loader">Загрузка свечей...</div>
            <div id="chart-container"></div>
        </section>

        <!-- ПРАВАЯ ПАНЕЛЬ: COIN LIBRARY -->
        <aside class="library-sidebar">
            <div class="lib-header">
                <div class="lib-title-row">
                    <span class="lib-title">COIN LIBRARY</span>
                    <span class="lib-count" id="lib-count">0 монет</span>
                </div>
                <div class="lib-market-tabs">
                    <button class="mkt-tab active" id="mkt-FUTURES" onclick="changeMarketType('FUTURES')">FUTURES</button>
                    <button class="mkt-tab" id="mkt-SPOT" onclick="changeMarketType('SPOT')">SPOT</button>
                </div>
                <div class="lib-search-row">
                    <input type="text" id="lib-search" class="lib-search" placeholder="Поиск монеты..." oninput="renderCoinLibrary()">
                    <select id="lib-sort" class="lib-sort" onchange="renderCoinLibrary()">
                        <option value="signals">⚡ Сигналы</option>
                        <option value="vol">📊 Объём 24ч</option>
                        <option value="gainers">🟢 Рост %</option>
                        <option value="losers">🔴 Падение %</option>
                    </select>
                </div>
            </div>
            <div class="lib-list" id="coin-library-list"></div>
        </aside>
    </main>
</div>

<!-- ВСПЛЫВАЮЩИЕ УВЕДОМЛЕНИЯ (TOASTS) -->
<div class="alerts-overlay" id="alerts-overlay"></div>

<!-- МОДАЛКА ЖУРНАЛА СИГНАЛОВ -->
<div class="drawer-bg" id="drawer-bg" onclick="closeDrawer()">
    <div class="drawer" onclick="event.stopPropagation()">
        <div class="drawer-head">
            <span>🔔 История сигналов за сегодня</span>
            <button class="top-btn" onclick="closeDrawer()">✕ Закрыть</button>
        </div>
        <div class="drawer-tabs">
            <button class="d-tab active" id="dtab-alerts" onclick="switchDrawerTab('alerts')">⚡ Аптики</button>
            <button class="d-tab" id="dtab-robots" onclick="switchDrawerTab('robots')">🤖 Роботы</button>
        </div>
        <div class="drawer-body">
            <div class="d-panel active" id="dpanel-alerts">
                <div id="drawer-upticks-list"></div>
            </div>
            <div class="d-panel" id="dpanel-robots">
                <div id="drawer-robots-list"></div>
            </div>
        </div>
    </div>
</div>

<script>
    const currentExchange = 'Binance';
    let currentMarket = 'FUTURES';
    let currentSymbol = 'BTCUSDT';
    let currentTimeframe = '1m';
    let isMuted = false;

    let tickersMap = {};
    let cachedUpticks = [];
    let cachedRobots = [];
    let lastUptickId = 0;
    let lastRobotId = 0;
    let firstLoadDone = false;
    let tigerWs = null;

    let chart = null;
    let candleSeries = null;
    let volumeSeries = null;
    let liveWs = null;
    let tradeWs = null;
    let chartLoadToken = 0;

    // Состояние плавной 60/120 FPS интерполяции текущей свечи
    let activeCandle = null;   // { time, open, high, low, close, volume }
    let targetClose = null;    // Целевая цена последнего тика
    let rafAnimId = null;

    // Буфер истории для секундного (1s) таймфрейма (до 3 дней назад, скользящее окно <= 25 000 баров для экономии RAM)
    const THREE_DAYS_SEC = 3 * 24 * 3600;
    const MAX_1S_BARS_IN_RAM = 25000;
    let secCandles = [];
    let secVols = [];
    let secEarliestMs = 0;
    let secMinLimitMs = 0;
    let secLoadingMore = false;
    let secHistoryExhausted = false;

    function fmtUsd(v) {
        const n = Number(v || 0);
        if (n >= 1e9) return '$' + (n / 1e9).toFixed(2) + 'B';
        if (n >= 1e6) return '$' + (n / 1e6).toFixed(1) + 'M';
        if (n >= 1e3) return '$' + Math.round(n / 1e3) + 'K';
        return '$' + Math.round(n);
    }

    function fmtPrice(p) {
        const n = Number(p || 0);
        if (n >= 1000) return n.toFixed(2);
        if (n >= 1) return n.toFixed(4);
        if (n >= 0.01) return n.toFixed(5);
        return n.toFixed(6);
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

    function toggleMute() {
        isMuted = !isMuted;
        if (isMuted && 'speechSynthesis' in window) {
            try { window.speechSynthesis.cancel(); } catch {}
        }
        const btn = document.getElementById('mute-btn');
        btn.className = 'top-btn ' + (isMuted ? 'muted' : 'on');
        btn.textContent = isMuted ? '🔇 Без звука' : '🔊 Звук';
    }

    function selectCoinFromAlert(symbol) {
        const cleanSym = String(symbol || '').toUpperCase().replace('-USDT-SWAP', 'USDT').replace('_USDT', 'USDT');
        currentMarket = 'FUTURES';
        document.getElementById('mkt-FUTURES').classList.add('active');
        document.getElementById('mkt-SPOT').classList.remove('active');
        selectCoin(cleanSym);
        loadMarketTickers();
    }

    /* ==================== ВСПЛЫВАЮЩИЕ УВЕДОМЛЕНИЯ (TOASTS) ==================== */
    function pushAlertToast({ kind, side, symbol, title, subtitle }) {
        const box = document.getElementById('alerts-overlay');
        const el = document.createElement('div');
        const cls = kind === 'ROBOT' ? 'robot' : (side === 'LONG' ? 'long' : 'short');
        el.className = 'alert-toast ' + cls;
        el.innerHTML = `
            <div class="at-top">
                <span class="at-badge ${cls}">${title}</span>
                <button class="at-close" onclick="event.stopPropagation(); this.closest('.alert-toast').remove()">✕</button>
            </div>
            <div class="at-body">${symbol} <span style="opacity:.7">(Binance)</span></div>
            <div class="at-sub">${subtitle} · Клик — открыть график</div>
        `;
        el.onclick = () => {
            selectCoinFromAlert(symbol);
            el.remove();
        };
        box.prepend(el);
        while (box.children.length > 4) {
            box.lastElementChild.remove();
        }
        setTimeout(() => {
            if (el.parentNode) el.remove();
        }, 7000);
    }

    /* ==================== ГРАФИК LIGHTWEIGHT CHARTS (60/120 FPS SMOOTH) ==================== */
    function startSmoothRenderLoop() {
        if (rafAnimId) cancelAnimationFrame(rafAnimId);
        let lastFrameTs = performance.now();

        function step(now) {
            const dt = Math.min(0.05, (now - lastFrameTs) / 1000);
            lastFrameTs = now;

            if (activeCandle && targetClose !== null && candleSeries) {
                const diff = targetClose - activeCandle.close;
                if (Math.abs(diff) > 0) {
                    // Экспоненциальное сглаживание под любую частоту монитора (60/120/144 Гц)
                    const alpha = 1 - Math.exp(-22 * dt);
                    const nextClose = Math.abs(diff) < Math.abs(targetClose) * 1e-7
                        ? targetClose
                        : activeCandle.close + diff * alpha;

                    activeCandle.close = nextClose;
                    if (nextClose > activeCandle.high) activeCandle.high = nextClose;
                    if (nextClose < activeCandle.low) activeCandle.low = nextClose;

                    candleSeries.update({
                        time: activeCandle.time,
                        open: activeCandle.open,
                        high: activeCandle.high,
                        low: activeCandle.low,
                        close: activeCandle.close,
                    });
                    if (volumeSeries && activeCandle.volume !== undefined) {
                        volumeSeries.update({
                            time: activeCandle.time,
                            value: activeCandle.volume,
                            color: activeCandle.close >= activeCandle.open
                                ? 'rgba(22,199,132,0.35)'
                                : 'rgba(234,57,67,0.35)',
                        });
                    }
                }
            }
            rafAnimId = requestAnimationFrame(step);
        }
        rafAnimId = requestAnimationFrame(step);
    }

    function initChart() {
        const container = document.getElementById('chart-container');
        chart = LightweightCharts.createChart(container, {
            layout: {
                background: { type: 'solid', color: '#080c12' },
                textColor: '#94a3b8',
                fontSize: 11,
            },
            grid: {
                vertLines: { color: 'rgba(255, 255, 255, 0.04)' },
                horzLines: { color: 'rgba(255, 255, 255, 0.04)' },
            },
            crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
            rightPriceScale: { borderColor: 'rgba(255, 255, 255, 0.08)' },
            timeScale: {
                borderColor: 'rgba(255, 255, 255, 0.08)',
                timeVisible: true,
                secondsVisible: true,
                rightOffset: 6,
                barSpacing: 8,
            },
            kineticScroll: {
                touch: true,
                mouse: true,
            },
            handleScroll: {
                mouseWheel: true,
                pressedMouseMove: true,
                horzTouchDrag: true,
                vertTouchDrag: true,
            },
            handleScale: {
                axisPressedMouseMove: true,
                mouseWheel: true,
                pinch: true,
            },
        });

        candleSeries = chart.addCandlestickSeries({
            upColor: '#16c784',
            downColor: '#ea3943',
            borderVisible: false,
            wickUpColor: '#16c784',
            wickDownColor: '#ea3943',
        });

        volumeSeries = chart.addHistogramSeries({
            priceFormat: { type: 'volume' },
            priceScaleId: '',
        });
        volumeSeries.priceScale().applyOptions({
            scaleMargins: { top: 0.82, bottom: 0 },
        });

        const ro = new ResizeObserver(() => {
            if (chart && container.clientWidth > 0 && container.clientHeight > 0) {
                chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
            }
        });
        ro.observe(container);

        // При прокрутке влево на 1s подгружаем более раннюю историю (в пределах 3 дней)
        chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
            if (!range || currentTimeframe !== '1s') return;
            if (range.from < 40 && !secLoadingMore && !secHistoryExhausted) {
                loadMore1sHistory();
            }
        });

        startSmoothRenderLoop();
    }

    function getKlineEndpoint(market, symbol, tf) {
        const base = market === 'FUTURES'
            ? 'https://fapi.binance.com/fapi/v1/klines'
            : 'https://api.binance.com/api/v3/klines';
        return `${base}?symbol=${symbol}&interval=${tf}&limit=300`;
    }

    function getAggTradesEndpoint(market, symbol, startMs, endMs) {
        const base = market === 'FUTURES'
            ? 'https://fapi.binance.com/fapi/v1/aggTrades'
            : 'https://api.binance.com/api/v3/aggTrades';
        return `${base}?symbol=${symbol}&startTime=${startMs}&endTime=${endMs}&limit=1000`;
    }

    function aggregateTradesTo1s(trades, startSec, endSec, anchorClose) {
        const buckets = new Map();
        for (const tr of trades) {
            const sec = Math.floor(Number(tr.T) / 1000);
            if (sec < startSec || sec > endSec) continue;
            const px = Number(tr.p);
            const qty = Number(tr.q);
            if (!px) continue;
            let b = buckets.get(sec);
            if (!b) {
                b = { time: sec, open: px, high: px, low: px, close: px, volume: qty };
                buckets.set(sec, b);
            } else {
                if (px > b.high) b.high = px;
                if (px < b.low) b.low = px;
                b.close = px;
                b.volume += qty;
            }
        }
        const sortedSecs = Array.from(buckets.keys()).sort((a, b) => a - b);
        const candles = [];
        const vols = [];
        let prevClose = anchorClose || (sortedSecs.length ? buckets.get(sortedSecs[0]).open : 0);

        for (const s of sortedSecs) {
            const b = buckets.get(s);
            if (prevClose > 0) b.open = prevClose;
            if (b.open > b.high) b.high = b.open;
            if (b.open < b.low) b.low = b.open;
            prevClose = b.close;
            candles.push({ time: b.time, open: b.open, high: b.high, low: b.low, close: b.close });
            vols.push({
                time: b.time,
                value: b.volume,
                color: b.close >= b.open ? 'rgba(22,199,132,0.35)' : 'rgba(234,57,67,0.35)'
            });
        }
        return { candles, vols };
    }

    async function fetch1sWindow(market, symbol, startMs, endMs, token) {
        // Загружаем порциями по 15 минут параллельно, чтобы мгновенно собрать плотный 1s-график
        const chunkMs = 15 * 60 * 1000;
        const reqs = [];
        for (let t = startMs; t < endMs; t += chunkMs) {
            const cEnd = Math.min(endMs, t + chunkMs - 1);
            reqs.push(
                fetch(getAggTradesEndpoint(market, symbol, t, cEnd))
                    .then(r => r.ok ? r.json() : [])
                    .catch(() => [])
            );
        }
        const parts = await Promise.all(reqs);
        if (token !== chartLoadToken) return null;
        const allTrades = [];
        for (const p of parts) {
            if (Array.isArray(p)) {
                for (let i = 0; i < p.length; i++) allTrades.push(p[i]);
            }
        }
        allTrades.sort((a, b) => Number(a.T) - Number(b.T));
        return aggregateTradesTo1s(allTrades, Math.floor(startMs / 1000), Math.floor(endMs / 1000), 0);
    }

    async function loadMore1sHistory() {
        if (secLoadingMore || secHistoryExhausted || secEarliestMs <= secMinLimitMs) {
            secHistoryExhausted = true;
            return;
        }
        secLoadingMore = true;
        const token = chartLoadToken;
        const loader = document.getElementById('chart-loader');
        loader.textContent = 'Подгрузка 1s истории (до 3 дней)...';
        loader.classList.add('show');

        try {
            const stepMs = 45 * 60 * 1000; // Подгружаем по 45 минут при скролле влево
            const toMs = secEarliestMs - 1;
            const fromMs = Math.max(secMinLimitMs, secEarliestMs - stepMs);
            const res = await fetch1sWindow(currentMarket, currentSymbol, fromMs, toMs, token);
            if (!res || token !== chartLoadToken) return;

            secEarliestMs = fromMs;
            if (secEarliestMs <= secMinLimitMs) secHistoryExhausted = true;

            if (res.candles.length) {
                const firstExistingTime = secCandles.length ? secCandles[0].time : Infinity;
                const olderC = res.candles.filter(c => c.time < firstExistingTime);
                const olderV = res.vols.filter(v => v.time < firstExistingTime);
                if (olderC.length) {
                    secCandles = olderC.concat(secCandles);
                    secVols = olderV.concat(secVols);
                    // Ограничиваем размер в RAM (скользящее окно, чтобы браузер не ел память)
                    if (secCandles.length > MAX_1S_BARS_IN_RAM) {
                        secCandles = secCandles.slice(0, MAX_1S_BARS_IN_RAM);
                        secVols = secVols.slice(0, MAX_1S_BARS_IN_RAM);
                    }
                    candleSeries.setData(secCandles);
                    volumeSeries.setData(secVols);
                }
            }
        } catch (e) {
            console.warn('1s history chunk error:', e);
        } finally {
            secLoadingMore = false;
            if (token === chartLoadToken) {
                loader.classList.remove('show');
                loader.textContent = 'Загрузка свечей...';
            }
        }
    }

    function parseBinanceCandles(raw) {
        const candles = [];
        const vols = [];
        if (!Array.isArray(raw)) return { candles, vols };
        for (const r of raw) {
            const t = Math.floor(Number(r[0]) / 1000);
            const o = Number(r[1]), h = Number(r[2]), l = Number(r[3]), c = Number(r[4]), v = Number(r[5]);
            candles.push({ time: t, open: o, high: h, low: l, close: c });
            vols.push({ time: t, value: v, color: c >= o ? 'rgba(22,199,132,0.35)' : 'rgba(234,57,67,0.35)' });
        }
        return { candles, vols };
    }

    function updateSignalMarkersOnChart() {
        if (!candleSeries) return;
        const markers = [];
        for (const u of cachedUpticks.slice(0, 30)) {
            if (u.symbol === currentSymbol && activeCandle) {
                markers.push({
                    time: activeCandle.time,
                    position: u.side === 'LONG' ? 'belowBar' : 'aboveBar',
                    color: u.side === 'LONG' ? '#16c784' : '#ea3943',
                    shape: u.side === 'LONG' ? 'arrowUp' : 'arrowDown',
                    text: 'UPTICK ' + u.side
                });
                break;
            }
        }
        try { candleSeries.setMarkers(markers); } catch {}
    }

    function startLiveCandleStream(market, symbol, tf) {
        if (liveWs) {
            try { liveWs.close(); } catch {}
            liveWs = null;
        }
        if (tradeWs) {
            try { tradeWs.close(); } catch {}
            tradeWs = null;
        }
        const sLow = symbol.toLowerCase();
        const baseWs = market === 'FUTURES'
            ? 'wss://fstream.binance.com/ws'
            : 'wss://stream.binance.com:9443/ws';

        if (tf === '1s') {
            // Для секундного таймфрейма строим бары по 1 сек прямо из потикового aggTrade без лишних запросов
            tradeWs = new WebSocket(`${baseWs}/${sLow}@aggTrade`);
            tradeWs.onmessage = (ev) => {
                try {
                    const d = JSON.parse(ev.data);
                    const px = Number(d.p);
                    const qty = Number(d.q || 0);
                    const tradeSec = Math.floor(Number(d.T || Date.now()) / 1000);
                    if (!px) return;

                    if (!activeCandle || tradeSec > activeCandle.time) {
                        const openPx = activeCandle ? activeCandle.close : px;
                        if (activeCandle) {
                            // Фиксируем предыдущую секунду в памяти (с обрезкой лимита RAM)
                            secCandles.push({ ...activeCandle });
                            secVols.push({
                                time: activeCandle.time,
                                value: activeCandle.volume || 0,
                                color: activeCandle.close >= activeCandle.open ? 'rgba(22,199,132,0.35)' : 'rgba(234,57,67,0.35)'
                            });
                            if (secCandles.length > MAX_1S_BARS_IN_RAM) {
                                secCandles.shift();
                                secVols.shift();
                            }
                        }
                        activeCandle = {
                            time: tradeSec,
                            open: openPx,
                            high: Math.max(openPx, px),
                            low: Math.min(openPx, px),
                            close: px,
                            volume: qty,
                        };
                        targetClose = px;
                        candleSeries.update(activeCandle);
                        volumeSeries.update({
                            time: tradeSec,
                            value: qty,
                            color: px >= openPx ? 'rgba(22,199,132,0.35)' : 'rgba(234,57,67,0.35)'
                        });
                    } else if (tradeSec === activeCandle.time) {
                        activeCandle.volume = (activeCandle.volume || 0) + qty;
                        targetClose = px;
                    }
                    document.getElementById('hud-price').textContent = fmtPrice(px);
                } catch {}
            };
            return;
        }

        // 1. Поток свечей (синхронизация открытия/закрытия бара и объёма)
        liveWs = new WebSocket(`${baseWs}/${sLow}@kline_${tf}`);
        liveWs.onmessage = (ev) => {
            try {
                const d = JSON.parse(ev.data);
                const k = d.k;
                if (!k) return;
                const t = Math.floor(Number(k.t) / 1000);
                const o = Number(k.o), h = Number(k.h), l = Number(k.l), c = Number(k.c), v = Number(k.v);

                if (!activeCandle || t > activeCandle.time) {
                    activeCandle = { time: t, open: o, high: h, low: l, close: c, volume: v };
                    targetClose = c;
                    candleSeries.update({ time: t, open: o, high: h, low: l, close: c });
                    volumeSeries.update({ time: t, value: v, color: c >= o ? 'rgba(22,199,132,0.35)' : 'rgba(234,57,67,0.35)' });
                } else if (t === activeCandle.time) {
                    activeCandle.open = o;
                    activeCandle.high = Math.max(activeCandle.high, h);
                    activeCandle.low = Math.min(activeCandle.low, l);
                    activeCandle.volume = v;
                    targetClose = c;
                }
                document.getElementById('hud-price').textContent = fmtPrice(c);
            } catch {}
        };

        // 2. Потиковый поток сделок aggTrade (нулевая задержка движения цены)
        tradeWs = new WebSocket(`${baseWs}/${sLow}@aggTrade`);
        tradeWs.onmessage = (ev) => {
            try {
            if (currentTimeframe === '1s') {
                // Первичная быстрая загрузка последнего 1 часа в 1s (3600 сек), остальное до 3 дней — по скроллу влево
                const nowMs = Date.now();
                secMinLimitMs = nowMs - THREE_DAYS_SEC * 1000;
                const initFromMs = nowMs - 60 * 60 * 1000;
                secEarliestMs = initFromMs;
                secHistoryExhausted = false;
                secLoadingMore = false;
                secCandles = [];
                secVols = [];

                const res = await fetch1sWindow(currentMarket, currentSymbol, initFromMs, nowMs, token);
                if (!res || token !== chartLoadToken) return;

                secCandles = res.candles;
                secVols = res.vols;
                if (secCandles.length) {
                    candleSeries.setData(secCandles);
                    volumeSeries.setData(secVols);
                    const last = secCandles[secCandles.length - 1];
                    const lastVol = secVols[secVols.length - 1];
                    activeCandle = {
                        time: last.time,
                        open: last.open,
                        high: last.high,
                        low: last.low,
                        close: last.close,
                        volume: lastVol ? lastVol.value : 0,
                    };
                    targetClose = last.close;
                    document.getElementById('hud-price').textContent = fmtPrice(last.close);
                    updateSignalMarkersOnChart();
                }
                startLiveCandleStream(currentMarket, currentSymbol, '1s');
                return;
            }

            const url = getKlineEndpoint(currentMarket, currentSymbol, currentTimeframe);
            const res = await fetch(url);
            const raw = await res.json();
            if (token !== chartLoadToken) return;

            const { candles, vols } = parseBinanceCandles(raw);
            if (candles.length) {
                candleSeries.setData(candles);
                volumeSeries.setData(vols);
                const last = candles[candles.length - 1];
                const lastVol = vols[vols.length - 1];
                activeCandle = {
                    time: last.time,
                    open: last.open,
                    high: last.high,
                    low: last.low,
                    close: last.close,
                    volume: lastVol ? lastVol.value : 0,
                };
                targetClose = last.close;
                document.getElementById('hud-price').textContent = fmtPrice(last.close);
                updateSignalMarkersOnChart();
            }
            startLiveCandleStream(currentMarket, currentSymbol, currentTimeframe);
        } catch (e) {
            console.warn('Kline error:', e);
        } finally {
            if (token === chartLoadToken) loader.classList.remove('show');
        }
    }

    /* ==================== COIN LIBRARY (ТОЛЬКО BINANCE) ==================== */
    async function loadMarketTickers() {
        try {
            const url = currentMarket === 'FUTURES'
                ? 'https://fapi.binance.com/fapi/v1/ticker/24hr'
                : 'https://api.binance.com/api/v3/ticker/24hr';
            const res = await fetch(url);
            const data = await res.json();
            const list = [];
            for (const it of (Array.isArray(data) ? data : [])) {
                const s = String(it.symbol || '');
                if (!s.endsWith('USDT')) continue;
                list.push({
                    symbol: s,
                    price: Number(it.lastPrice || 0),
                    changePct: Number(it.priceChangePercent || 0),
                    vol24h: Number(it.quoteVolume || 0)
                });
            }

            tickersMap = {};
            for (const item of list) {
                if (item.price > 0) tickersMap[item.symbol] = item;
            }
            if (!tickersMap[currentSymbol] && list.length) {
                currentSymbol = list[0].symbol;
                loadChartData();
            }
            renderCoinLibrary();
        } catch (e) {
            console.warn('Binance tickers error:', e);
        }
    }

    function renderCoinLibrary() {
        const q = (document.getElementById('lib-search').value || '').trim().toUpperCase();
        const sortBy = document.getElementById('lib-sort').value;

        const signalWeight = {};
        cachedUpticks.slice(0, 25).forEach((u, idx) => {
            signalWeight[u.symbol] = Math.max(signalWeight[u.symbol] || 0, 1000 - idx);
        });
        cachedRobots.slice(0, 25).forEach((r, idx) => {
            signalWeight[r.symbol] = Math.max(signalWeight[r.symbol] || 0, 500 - idx);
        });

        let items = Object.values(tickersMap);
        if (q) {
            items = items.filter(x => x.symbol.includes(q));
        } else {
            items = items.filter(x => x.vol24h >= 50000 || signalWeight[x.symbol]);
        }

        items.sort((a, b) => {
            if (sortBy === 'signals') {
                const sa = signalWeight[a.symbol] || 0;
                const sb = signalWeight[b.symbol] || 0;
                if (sb !== sa) return sb - sa;
                return b.vol24h - a.vol24h;
            }
            if (sortBy === 'gainers') return b.changePct - a.changePct;
            if (sortBy === 'losers') return a.changePct - b.changePct;
            return b.vol24h - a.vol24h;
        });

        const top = items.slice(0, 140);
        document.getElementById('lib-count').textContent = items.length + ' монет';

        const upSet = new Set(cachedUpticks.slice(0, 20).map(u => u.symbol));
        const robSet = new Set(cachedRobots.slice(0, 20).map(r => r.symbol));

        document.getElementById('coin-library-list').innerHTML = top.map(it => {
            const isAct = it.symbol === currentSymbol;
            const isUp = it.changePct >= 0;
            let badge = '';
            if (upSet.has(it.symbol)) badge = '<span class="coin-sig-dot">⚡ UP</span>';
            else if (robSet.has(it.symbol)) badge = '<span class="coin-sig-dot rob">🤖 BOT</span>';

            return `
                <div class="coin-item ${isAct ? 'active' : ''}" onclick="selectCoin('${it.symbol}')">
                    <div class="coin-left">
                        <div class="coin-sym-row">
                            <span class="coin-sym">${it.symbol}</span>
                            ${badge}
                        </div>
                        <span class="coin-vol">Vol: ${fmtUsd(it.vol24h)}</span>
                    </div>
                    <div class="coin-right">
                        <div class="coin-px">${fmtPrice(it.price)}</div>
                        <div class="coin-pct ${isUp ? 'up' : 'dn'}">${isUp ? '+' : ''}${it.changePct.toFixed(2)}%</div>
                    </div>
                </div>
            `;
        }).join('');
    }

    function selectCoin(sym) {
        currentSymbol = sym;
        renderCoinLibrary();
        loadChartData();
    }

    function changeMarketType(mkt) {
        currentMarket = mkt;
        document.getElementById('mkt-FUTURES').classList.toggle('active', mkt === 'FUTURES');
        document.getElementById('mkt-SPOT').classList.toggle('active', mkt === 'SPOT');
        loadMarketTickers();
        loadChartData();
    }

    function changeTimeframe(tf) {
        currentTimeframe = tf;
        document.querySelectorAll('.tf-btn').forEach(b => b.classList.toggle('active', b.dataset.tf === tf));
        loadChartData();
    }

    /* ==================== TIGER.TRADE ==================== */
    function connectTiger() {
        const btn = document.getElementById('tiger-btn');
        try {
            if (tigerWs && tigerWs.readyState === 1) return;
            tigerWs = new WebSocket('ws://127.0.0.1:21310');
            tigerWs.onopen = () => {
                btn.className = 'top-btn on';
                btn.textContent = '🐯 ON';
            };
            tigerWs.onclose = () => {
                btn.className = 'top-btn';
                btn.textContent = '🐯 Tiger';
            };
        } catch {}
    }

    function openInTiger(exchange, symbol) {
    function openInTiger(symbol) {
        if (!tigerWs || tigerWs.readyState !== 1) return;
        try {
            tigerWs.send(JSON.stringify({
                action: 'SetTicker',
                exchange: currentMarket === 'FUTURES' ? 'BINANCEF' : 'BINANCE',
                ticker: symbol,
                group: 1
            }));
        } catch {}
    }

    /* ==================== ЖУРНАЛ СИГНАЛОВ ==================== */
    function openDrawer(tab) {
        document.getElementById('drawer-bg').classList.add('open');
        switchDrawerTab(tab);
    }

    function closeDrawer() {
        document.getElementById('drawer-bg').classList.remove('open');
    }

    function switchDrawerTab(tab) {
        ['alerts', 'robots'].forEach(t => {
            document.getElementById('dtab-' + t).classList.toggle('active', t === tab);
            document.getElementById('dpanel-' + t).classList.toggle('active', t === tab);
        });
    }

    function renderDrawerHistory() {
        document.getElementById('alerts-badge').textContent = cachedUpticks.length + cachedRobots.length;

        const upBox = document.getElementById('drawer-upticks-list');
        upBox.innerHTML = cachedUpticks.length ? cachedUpticks.slice(0, 40).map(u => `
            <div class="hist-card ${u.side === 'LONG' ? '' : 'short'}" onclick="selectCoinFromAlert('${u.symbol}'); closeDrawer();">
                <div>
                    <b>${u.symbol}</b> <span style="opacity:.7">(Binance)</span>
                    <div style="font-size:11px;color:var(--muted)">Цена: ${u.price} · Плотность: ${fmtUsd(u.wall_usd)} · ${u.utc_time}</div>
                </div>
                <span style="font-weight:800;color:${u.side === 'LONG' ? 'var(--long)' : 'var(--short)'}">${u.side}</span>
            </div>
        `).join('') : '<div style="color:var(--muted);text-align:center;padding:16px">Аптиков на Binance за сегодня пока нет</div>';

        const robBox = document.getElementById('drawer-robots-list');
        robBox.innerHTML = cachedRobots.length ? cachedRobots.slice(0, 40).map(r => `
            <div class="hist-card ${r.side === 'BUY' ? '' : 'short'}" onclick="selectCoinFromAlert('${r.symbol}'); closeDrawer();">
                <div>
                    <b>${r.symbol}</b> <span style="opacity:.7">(Binance)</span>
                    <div style="font-size:11px;color:var(--muted)">${fmtUsd(r.total_usd)} · ${r.prints_count}× / ${r.avg_interval_sec}с · ${r.utc_time}</div>
                </div>
                <span style="font-weight:800;color:${r.side === 'BUY' ? 'var(--long)' : 'var(--short)'}">${r.side === 'BUY' ? 'ПОКУПАШ' : 'ПРОДАВАШ'}</span>
            </div>
        `).join('') : '<div style="color:var(--muted);text-align:center;padding:16px">Сигналов роботов на Binance за сегодня пока нет</div>';
    }

    /* ==================== ОПРОС СИГНАЛОВ ИЗ ЛОКАЛЬНОЙ БД ==================== */
    async function loadScreenerSignals() {
        try {
            const res = await fetch('/api/signals');
            if (!res.ok) return;
            const data = await res.json();

            cachedUpticks = data.upticks || [];
            cachedRobots = data.robots || [];

            if (cachedUpticks.length) {
                const topUp = cachedUpticks[0];
                if (firstLoadDone && topUp.id > lastUptickId) {
                    const isL = topUp.side === 'LONG';
                    pushAlertToast({
                        kind: 'UPTICK',
                        side: topUp.side,
                        symbol: topUp.symbol,
                        title: `⚡ UPTICK ${topUp.side}!`,
                        subtitle: `Цена: ${topUp.price} · Плотность: ${fmtUsd(topUp.wall_usd)}`
                    });
                    const sideRu = isL ? 'Лонг' : 'Шорт';
                    speakText(`Аптик на Бинанс. ${baseCoin(topUp.symbol)}. ${sideRu}.`);
                }
                lastUptickId = Math.max(lastUptickId, topUp.id);
            }

            if (cachedRobots.length) {
                const topRob = cachedRobots[0];
                if (firstLoadDone && topRob.id > lastRobotId) {
                    const isB = topRob.side === 'BUY';
                    const who = isB ? 'ПОКУПАШ' : 'ПРОДАВАШ';
                    pushAlertToast({
                        kind: 'ROBOT',
                        side: isB ? 'LONG' : 'SHORT',
                        symbol: topRob.symbol,
                        title: `🤖 ${who} Active!`,
                        subtitle: `${fmtUsd(topRob.total_usd)} · ${topRob.prints_count}× / ${topRob.avg_interval_sec}с`
                    });
                    speakText(`${isB ? 'Покупаш' : 'Продаваш'} на Бинанс. ${baseCoin(topRob.symbol)}.`);
                }
                lastRobotId = Math.max(lastRobotId, topRob.id);
            }

            firstLoadDone = true;
            renderDrawerHistory();
            renderCoinLibrary();
            updateSignalMarkersOnChart();
        } catch {}
    }

    window.addEventListener('DOMContentLoaded', () => {
        initChart();
        connectTiger();
        loadMarketTickers();
        loadChartData();
        loadScreenerSignals();
        setInterval(loadScreenerSignals, 1500);
        setInterval(loadMarketTickers, 12000);
    });
</script>
</body>
</html>
"""


def _read_signals_from_sqlite() -> Dict[str, List[Dict[str, Any]]]:
    """Читает последние сигналы только по Binance из локальной SQLite-базы uptick_bot.db."""
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if not os.path.exists(UPTICK_DB_PATH):
        return {"upticks": [], "robots": []}
    try:
        uri = f"file:{UPTICK_DB_PATH}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT id, utc_time, exchange, symbol, side, price, wall_usd, volume_24h_usd "
            "FROM upticks WHERE utc_date = ? AND exchange = 'Binance' ORDER BY id DESC LIMIT 60",
            (today_utc,),
        )
        upticks = [dict(r) for r in cur.fetchall()]

        cur.execute(
            "SELECT id, utc_time, exchange, symbol, side, price, total_usd, prints_count, avg_interval_sec "
            "FROM robots WHERE utc_date = ? AND exchange = 'Binance' ORDER BY id DESC LIMIT 60",
            (today_utc,),
        )
        robots = [dict(r) for r in cur.fetchall()]
        conn.close()
        return {"upticks": upticks, "robots": robots}
    except Exception:
        return {"upticks": [], "robots": []}


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(SCREENER_HTML)


@app.get("/api/signals")
async def api_signals() -> JSONResponse:
    return JSONResponse(_read_signals_from_sqlite())


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8002"))
    uvicorn.run(app, host="0.0.0.0", port=port)
