"""
Poll aisstream.io for configured vessels, detect sustained start/stop motion,
and notify via Telegram. Designed for Cloud Functions (2nd gen) + Scheduler.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import functions_framework
import requests
import websockets
from google.cloud import firestore

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

KNOTS_TO_KMH = 1.852
AIS_WS_URL = "wss://stream.aisstream.io/v0/stream"
# Class A + Class B position reports (sailing yachts are usually Class B)
AIS_MESSAGE_TYPES = [
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
]


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def parse_vessels() -> list[dict[str, str]]:
    """
    VESSELS format: "MMSI:Name,MMSI:Name"
    Falls back to VESSEL_MMSI / VESSEL_NAME for single-vessel configs.
    """
    raw = os.environ.get("VESSELS", "").strip()
    vessels: list[dict[str, str]] = []
    if raw:
        for part in raw.split(","):
            part = part.strip()
            if not part:
                continue
            if ":" not in part:
                raise RuntimeError(f"Invalid VESSELS entry (want MMSI:Name): {part}")
            mmsi, name = part.split(":", 1)
            vessels.append({"mmsi": mmsi.strip(), "name": name.strip()})
    else:
        vessels.append(
            {
                "mmsi": _env("VESSEL_MMSI", "235100165"),
                "name": os.environ.get("VESSEL_NAME", "ZUMA BLUE").strip('"'),
            }
        )
    if not vessels:
        raise RuntimeError("No vessels configured")
    return vessels


def _cfg() -> dict[str, Any]:
    return {
        "vessels": parse_vessels(),
        "speed_threshold_kmh": float(os.environ.get("SPEED_THRESHOLD_KMH", "1.0")),
        "sustain_minutes": int(os.environ.get("SUSTAIN_MINUTES", "5")),
        "ais_listen_seconds": float(os.environ.get("AIS_LISTEN_SECONDS", "55")),
        "ais_api_key": _env("AISSTREAM_API_KEY"),
        "telegram_bot_token": _env("TELEGRAM_BOT_TOKEN"),
        "telegram_chat_id": _env("TELEGRAM_CHAT_ID"),
    }


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_ts(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    return None


def _extract_position(message: dict[str, Any]) -> dict[str, Any] | None:
    message_type = message.get("MessageType")
    if message_type not in AIS_MESSAGE_TYPES:
        return None

    body = message.get("Message", {}).get(message_type, {})
    metadata = message.get("Metadata", {})
    sog_knots = body.get("Sog")
    if sog_knots is None:
        return None

    # AIS uses 102.3 as "not available" for SOG on some decoders
    if float(sog_knots) >= 102.2:
        logger.info("Ignoring unavailable SOG value: %s", sog_knots)
        return None

    mmsi = body.get("UserID") or metadata.get("MMSI") or metadata.get("ShipMMSI")
    if mmsi is None:
        return None

    lat = body.get("Latitude", metadata.get("Latitude"))
    lon = body.get("Longitude", metadata.get("Longitude"))
    return {
        "mmsi": str(mmsi),
        "sog_knots": float(sog_knots),
        "latitude": float(lat) if lat is not None else None,
        "longitude": float(lon) if lon is not None else None,
        "message_type": message_type,
        "received_at": _now().isoformat(),
    }


def _default_bounding_boxes() -> list[list[list[float]]]:
    """
    Geographic listen areas. aisstream's FiltersShipMMSI has proven unreliable
    on the free feed, so we subscribe by region and filter MMSIs client-side.

    Covers English Channel / North Sea / Benelux — where ZUMA BLUE was last seen
    and where Dutch-flagged vessels (244…) typically transmit.
    """
    raw = os.environ.get("AIS_BOUNDING_BOXES", "").strip()
    if raw:
        return json.loads(raw)
    return [
        # SW England → Denmark / NL coast
        [[49.0, -6.0], [56.0, 10.0]],
    ]


def _boxes_from_last_positions(
    db: firestore.Client, mmsis: list[str], pad_deg: float = 1.5
) -> list[list[list[float]]]:
    """Add tight boxes around each vessel's last known Firestore position."""
    boxes: list[list[list[float]]] = []
    for mmsi in mmsis:
        snap = get_state_ref(db, mmsi).get()
        if not snap.exists:
            continue
        data = snap.to_dict() or {}
        lat, lon = data.get("last_latitude"), data.get("last_longitude")
        if lat is None or lon is None:
            continue
        boxes.append(
            [
                [float(lat) - pad_deg, float(lon) - pad_deg],
                [float(lat) + pad_deg, float(lon) + pad_deg],
            ]
        )
    return boxes


async def fetch_latest_ais_positions(
    api_key: str,
    mmsis: list[str],
    listen_seconds: float,
    bounding_boxes: list[list[list[float]]] | None = None,
) -> dict[str, dict[str, Any]]:
    """
    Open one short-lived WebSocket and collect the latest position for each MMSI.
    Returns a dict keyed by MMSI string (missing keys = no message in window).

    Note: we intentionally do NOT use FiltersShipMMSI — it often returns nothing
    even for vessels visible in the same geographic subscription.
    """
    wanted = {str(m) for m in mmsis}
    found: dict[str, dict[str, Any]] = {}
    boxes = bounding_boxes or _default_bounding_boxes()

    subscribe = {
        "APIKey": api_key,
        "BoundingBoxes": boxes,
        "FilterMessageTypes": AIS_MESSAGE_TYPES,
    }

    try:
        async with websockets.connect(
            AIS_WS_URL,
            open_timeout=10,
            close_timeout=5,
            ping_interval=20,
            ping_timeout=20,
        ) as ws:
            await ws.send(json.dumps(subscribe))
            loop = asyncio.get_running_loop()
            deadline = loop.time() + listen_seconds

            while len(found) < len(wanted):
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                except asyncio.TimeoutError:
                    break

                message = json.loads(raw)
                position = _extract_position(message)
                if position is None:
                    continue
                mmsi = position["mmsi"]
                if mmsi not in wanted:
                    continue
                # Keep first hit per vessel (fresh enough for a 5-min poll)
                if mmsi not in found:
                    found[mmsi] = position
                    logger.info(
                        "Got AIS for %s: %.2f kn (%s)",
                        mmsi,
                        position["sog_knots"],
                        position["message_type"],
                    )
    except Exception:
        logger.exception("AIS WebSocket error")
        raise

    missing = wanted - set(found)
    if missing:
        logger.warning(
            "No AIS position within %.0fs for MMSIs: %s",
            listen_seconds,
            ", ".join(sorted(missing)),
        )
    return found


def send_telegram(bot_token: str, chat_id: str, text: str) -> None:
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    response = requests.post(
        url,
        json={"chat_id": chat_id, "text": text, "disable_web_page_preview": True},
        timeout=15,
    )
    response.raise_for_status()
    payload = response.json()
    if not payload.get("ok"):
        raise RuntimeError(f"Telegram API error: {payload}")


def get_state_ref(db: firestore.Client, mmsi: str) -> firestore.DocumentReference:
    return db.collection("vessel_state").document(str(mmsi))


def evaluate_state(
    *,
    doc: dict[str, Any],
    is_moving: bool,
    speed_kmh: float,
    latitude: float | None,
    longitude: float | None,
    sustain_minutes: int,
    now: datetime,
) -> tuple[dict[str, Any], str | None]:
    """
    Returns (updated_doc, notification_text_or_None).

    Confirmed state only flips after the new motion state has been observed
    continuously for sustain_minutes (default 5).
    First observation sends a one-time "now tracking" status so setup can be verified.
    """
    updated = dict(doc)
    updated.update(
        {
            "last_speed_kmh": speed_kmh,
            "last_latitude": latitude,
            "last_longitude": longitude,
            "last_seen": now,
            "updated_at": now,
        }
    )

    confirmed = updated.get("is_moving")
    name = updated.get("vessel_name", "Vessel")
    notification: str | None = None

    # First observation: establish baseline + send setup confirmation
    if confirmed is None:
        updated["is_moving"] = is_moving
        updated["pending_is_moving"] = None
        updated["pending_since"] = None
        updated["consecutive_ticks"] = 0
        status = "moving" if is_moving else "stopped"
        notification = (
            f"📡 Now tracking {name}.\n"
            f"Currently {status} at {speed_kmh:.1f} km/h"
        )
        if latitude is not None and longitude is not None:
            notification += f"\nPosition: {latitude:.5f}, {longitude:.5f}"
            notification += f"\nhttps://www.google.com/maps?q={latitude},{longitude}"
        logger.info("Bootstrapped state is_moving=%s speed=%.2f km/h", is_moving, speed_kmh)
        return updated, notification

    if is_moving == confirmed:
        updated["pending_is_moving"] = None
        updated["pending_since"] = None
        updated["consecutive_ticks"] = 0
        return updated, None

    # Observed state differs from confirmed → start or continue pending window
    pending = updated.get("pending_is_moving")
    pending_since = _parse_ts(updated.get("pending_since"))

    if pending != is_moving or pending_since is None:
        updated["pending_is_moving"] = is_moving
        updated["pending_since"] = now
        updated["consecutive_ticks"] = 1
        logger.info(
            "Pending state change to is_moving=%s started at %s (speed=%.2f km/h)",
            is_moving,
            now.isoformat(),
            speed_kmh,
        )
        return updated, None

    elapsed = now - pending_since
    updated["consecutive_ticks"] = int(updated.get("consecutive_ticks") or 0) + 1

    if elapsed < timedelta(minutes=sustain_minutes):
        logger.info(
            "Pending state is_moving=%s for %ss (need %s min)",
            is_moving,
            int(elapsed.total_seconds()),
            sustain_minutes,
        )
        return updated, None

    # Sustained long enough → confirm flip and notify
    updated["is_moving"] = is_moving
    updated["pending_is_moving"] = None
    updated["pending_since"] = None
    updated["state_changed_at"] = now
    updated["consecutive_ticks"] = 0

    if is_moving:
        notification = (
            f"⛵ {name} has started moving.\n"
            f"Speed: {speed_kmh:.1f} km/h"
        )
    else:
        notification = (
            f"⚓ {name} has stopped.\n"
            f"Speed: {speed_kmh:.1f} km/h"
        )

    if latitude is not None and longitude is not None:
        notification += f"\nPosition: {latitude:.5f}, {longitude:.5f}"
        notification += f"\nhttps://www.google.com/maps?q={latitude},{longitude}"

    logger.info("State flipped to is_moving=%s", is_moving)
    return updated, notification


def process_vessel(
    *,
    db: firestore.Client,
    vessel: dict[str, str],
    position: dict[str, Any] | None,
    cfg: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    mmsi = vessel["mmsi"]
    name = vessel["name"]
    ref = get_state_ref(db, mmsi)
    snap = ref.get()
    doc = snap.to_dict() if snap.exists else {}
    doc.setdefault("vessel_name", name)
    doc.setdefault("mmsi", mmsi)

    if position is None:
        doc["last_poll_at"] = now
        doc["last_poll_status"] = "no_ais_message"
        ref.set(doc, merge=True)
        return {
            "status": "no_ais_message",
            "mmsi": mmsi,
            "vessel_name": name,
            "message": "No AIS position received in listen window; state unchanged.",
        }

    speed_kmh = position["sog_knots"] * KNOTS_TO_KMH
    is_moving = speed_kmh >= cfg["speed_threshold_kmh"]

    updated, notification = evaluate_state(
        doc=doc,
        is_moving=is_moving,
        speed_kmh=speed_kmh,
        latitude=position.get("latitude"),
        longitude=position.get("longitude"),
        sustain_minutes=cfg["sustain_minutes"],
        now=now,
    )
    updated["last_poll_at"] = now
    updated["last_poll_status"] = "ok"
    updated["last_sog_knots"] = position["sog_knots"]
    updated["last_message_type"] = position["message_type"]
    updated["vessel_name"] = name
    updated["mmsi"] = mmsi

    ref.set(updated, merge=True)

    if notification:
        send_telegram(cfg["telegram_bot_token"], cfg["telegram_chat_id"], notification)

    return {
        "status": "ok",
        "mmsi": mmsi,
        "vessel_name": name,
        "speed_kmh": round(speed_kmh, 2),
        "is_moving_observed": is_moving,
        "is_moving_confirmed": updated.get("is_moving"),
        "notified": bool(notification),
        "latitude": position.get("latitude"),
        "longitude": position.get("longitude"),
    }


def run_check() -> dict[str, Any]:
    cfg = _cfg()
    vessels = cfg["vessels"]
    now = _now()
    mmsis = [v["mmsi"] for v in vessels]

    db = firestore.Client()
    boxes = _default_bounding_boxes() + _boxes_from_last_positions(db, mmsis)

    positions = asyncio.run(
        fetch_latest_ais_positions(
            cfg["ais_api_key"],
            mmsis,
            cfg["ais_listen_seconds"],
            bounding_boxes=boxes,
        )
    )

    results = [
        process_vessel(
            db=db,
            vessel=vessel,
            position=positions.get(vessel["mmsi"]),
            cfg=cfg,
            now=now,
        )
        for vessel in vessels
    ]

    return {"status": "ok", "checked_at": now.isoformat(), "vessels": results}


@functions_framework.http
def monitor_boat(request):
    """HTTP entry point for Cloud Scheduler."""
    try:
        result = run_check()
        return (json.dumps(result), 200, {"Content-Type": "application/json"})
    except Exception as exc:
        logger.exception("monitor_boat failed")
        return (
            json.dumps({"status": "error", "error": str(exc)}),
            500,
            {"Content-Type": "application/json"},
        )


if __name__ == "__main__":
    # Local manual run: python main.py
    print(json.dumps(run_check(), indent=2, default=str))
