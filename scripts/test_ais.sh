#!/usr/bin/env bash
# Quick local AIS connectivity test (no Firestore / no Telegram required).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [[ -f "$ROOT/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT/.env"
  set +a
fi

: "${AISSTREAM_API_KEY:?Set AISSTREAM_API_KEY}"
: "${VESSEL_MMSI:=235100165}"
: "${AIS_LISTEN_SECONDS:=50}"

python3 - <<PY
import asyncio, json, os
import websockets

API_KEY = os.environ["AISSTREAM_API_KEY"]
MMSI = os.environ.get("VESSEL_MMSI", "235100165")
LISTEN = float(os.environ.get("AIS_LISTEN_SECONDS", "50"))

async def main():
    subscribe = {
        "APIKey": API_KEY,
        "BoundingBoxes": [[[-90, -180], [90, 180]]],
        "FiltersShipMMSI": [str(MMSI)],
        "FilterMessageTypes": [
            "PositionReport",
            "StandardClassBPositionReport",
            "ExtendedClassBPositionReport",
        ],
    }
    print(f"Listening up to {LISTEN:.0f}s for MMSI {MMSI}...")
    async with websockets.connect("wss://stream.aisstream.io/v0/stream") as ws:
        await ws.send(json.dumps(subscribe))
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=LISTEN)
        except asyncio.TimeoutError:
            print("No message received. Vessel may be offline / out of AIS coverage right now.")
            return
        msg = json.loads(raw)
        print(json.dumps(msg, indent=2)[:4000])

asyncio.run(main())
PY
