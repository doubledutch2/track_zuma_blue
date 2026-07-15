#!/usr/bin/env bash
# After you open Telegram and send any message to your bot, run this to print your chat ID.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [[ -f "$ROOT/.env" ]]; then
  # shellcheck disable=SC1091
  set -a
  source "$ROOT/.env"
  set +a
fi

TOKEN="${TELEGRAM_BOT_TOKEN:-}"
if [[ -z "$TOKEN" ]]; then
  echo "Set TELEGRAM_BOT_TOKEN in .env first." >&2
  exit 1
fi

echo "Fetching updates for your bot..."
RESP="$(curl -sS "https://api.telegram.org/bot${TOKEN}/getUpdates")"
CHAT_ID="$(RESP="$RESP" python3 - <<'PY'
import json, os, sys
data = json.loads(os.environ["RESP"])
if not data.get("ok"):
    print("Telegram error:", data, file=sys.stderr)
    sys.exit(1)
results = data.get("result") or []
if not results:
    print("NO_MESSAGES")
    sys.exit(0)
seen = []
for update in results:
    msg = update.get("message") or update.get("edited_message") or {}
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    if chat_id is None or chat_id in seen:
        continue
    seen.append(chat_id)
    name = " ".join(filter(None, [chat.get("first_name"), chat.get("last_name")])) or chat.get("title") or chat.get("username") or "(unknown)"
    print(f"FOUND\t{chat_id}\t{name}")
PY
)"

if [[ "$CHAT_ID" == "NO_MESSAGES" || -z "$CHAT_ID" ]]; then
  echo "No messages yet."
  echo "1. Open Telegram and find your bot"
  echo "2. Tap Start / send any message (e.g. hi)"
  echo "3. Re-run: ./scripts/get_telegram_chat_id.sh"
  exit 2
fi

echo "$CHAT_ID" | while IFS=$'\t' read -r status id name; do
  [[ "$status" == "FOUND" ]] || continue
  echo "Chat ID: ${id}  (${name})"
  echo ""
  echo "Add this to .env:"
  echo "TELEGRAM_CHAT_ID=${id}"
done
