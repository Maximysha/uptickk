#!/data/data/com.termux/files/usr/bin/bash
# Скрипт запуска Uptick & Robot & Density бота 24/7 на Android (Termux)
# с автоперезапуском и автоматическим Cloudflare Tunnel для Telegram Mini App.

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR" || exit 1

# Защита от дублей: убиваем любые старые копии бота перед стартом
pkill -f "python3 uptick_detector.py" 2>/dev/null || true
pkill -f "cloudflared tunnel" 2>/dev/null || true
sleep 1

# Запрещаем Android усыплять процессор
if command -v termux-wake-lock >/dev/null 2>&1; then
    termux-wake-lock
    echo "[Termux] Wake-lock активирован (процессор не уснёт)."
fi

# Проверяем .env
if [ ! -f ".env" ]; then
    echo "[!] Файл .env не найден! Создаю из .env.example..."
    cp .env.example .env
    echo "[!] Открой .env (nano .env), впиши DISCORD_WEBHOOK_URL / BOT_TOKEN и запусти скрипт снова."
    exit 1
fi

LOG_FILE="$SCRIPT_DIR/bot.log"
TUNNEL_LOG="$SCRIPT_DIR/tunnel.log"
TUNNEL_PID=""

cleanup() {
    if [ -n "$TUNNEL_PID" ]; then
        kill "$TUNNEL_PID" 2>/dev/null
    fi
}
trap cleanup EXIT INT TERM

# Если установлен cloudflared — автоматически поднимаем HTTPS-туннель для Telegram Mini App
if command -v cloudflared >/dev/null 2>&1; then
    echo "[Cloudflare] Запускаю HTTPS-туннель на порт 8000..."
    rm -f "$TUNNEL_LOG"
    cloudflared tunnel --no-autoupdate --url http://127.0.0.1:8000 > "$TUNNEL_LOG" 2>&1 &
    TUNNEL_PID=$!

    CF_URL=""
    for i in $(seq 1 20); do
        CF_URL=$(grep -oE 'https://[a-zA-Z0-9.-]+\.trycloudflare\.com' "$TUNNEL_LOG" | head -n 1)
        if [ -n "$CF_URL" ]; then
            break
        fi
        sleep 1
    done

    if [ -n "$CF_URL" ]; then
        export WEBAPP_URL="${CF_URL}/webapp"
        echo "[Cloudflare] Mini App доступен по адресу: $WEBAPP_URL"
    else
        echo "[Cloudflare] Не удалось получить URL за 20с (бот запустится без Mini App, проверь tunnel.log)."
    fi
else
    echo "[Info] cloudflared не установлен — Mini App доступен локально: http://127.0.0.1:8000/webapp"
fi

echo "[Termux] Запуск бота 24/7... Логи пишутся в $LOG_FILE"

while true; do
    echo "===== START $(date -u '+%Y-%m-%d %H:%M:%S UTC') | WEBAPP_URL=${WEBAPP_URL:-none} =====" >> "$LOG_FILE"
    python3 uptick_detector.py >> "$LOG_FILE" 2>&1
    EXIT_CODE=$?
    echo "===== EXIT ($EXIT_CODE) $(date -u '+%Y-%m-%d %H:%M:%S UTC') — рестарт через 3с =====" >> "$LOG_FILE"
    tail -n 2000 "$LOG_FILE" > "${LOG_FILE}.tmp" && mv "${LOG_FILE}.tmp" "$LOG_FILE"
    sleep 3
done
