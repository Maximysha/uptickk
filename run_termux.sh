#!/data/data/com.termux/files/usr/bin/bash
# Скрипт запуска Uptick & Robot бота 24/7 на Android (Termux) с автоперезапуском.

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR" || exit 1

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
echo "[Termux] Запуск бота 24/7... Логи пишутся в $LOG_FILE"

while true; do
    echo "===== START $(date -u '+%Y-%m-%d %H:%M:%S UTC') =====" >> "$LOG_FILE"
    python3 uptick_detector.py >> "$LOG_FILE" 2>&1
    EXIT_CODE=$?
    echo "===== EXIT ($EXIT_CODE) $(date -u '+%Y-%m-%d %H:%M:%S UTC') — рестарт через 3с =====" >> "$LOG_FILE"
    # Подрезаем лог, чтобы не забивал память телефона (храним последние 2000 строк)
    tail -n 2000 "$LOG_FILE" > "${LOG_FILE}.tmp" && mv "${LOG_FILE}.tmp" "$LOG_FILE"
    sleep 3
done
