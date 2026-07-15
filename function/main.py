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
        "vesselapi_api_key": os.environ.get("VESSELAPI_API_KEY", "").strip(),
        "marinesia_api_key": os.environ.get("MARINESIA_API_KEY", "").strip(),
        # Free VesselAPI ~150 calls/month → default 4/day
        "vesselapi_max_calls_per_day": int(os.environ.get("VESSELAPI_MAX_CALLS_PER_DAY", "4")),
        # Free Marinesia = 1 req/hour
        "marinesia_min_interval_minutes": int(
            os.environ.get("MARINESIA_MIN_INTERVAL_MINUTES", "60")
        ),
        # Secondary sources (Marinesia / VesselAPI) only for this MMSI
        "fallback_mmsi": os.environ.get("FALLBACK_MMSI", "235100165").strip(),
        "max_position_age_minutes": int(os.environ.get("MAX_POSITION_AGE_MINUTES", "120")),
        "coverage_gap_alert_hours": int(os.environ.get("COVERAGE_GAP_ALERT_HOURS", "6")),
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
        "source": "aisstream",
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


def _meta_ref(db: firestore.Client, doc_id: str) -> firestore.DocumentReference:
    return db.collection("meta").document(doc_id)


def _vesselapi_quota_ref(db: firestore.Client) -> firestore.DocumentReference:
    return _meta_ref(db, "vesselapi_quota")


def _marinesia_quota_ref(db: firestore.Client) -> firestore.DocumentReference:
    return _meta_ref(db, "marinesia_quota")


def _coverage_gap_ref(db: firestore.Client) -> firestore.DocumentReference:
    return _meta_ref(db, "coverage_gap_alert")


def _vesselapi_budget_remaining(db: firestore.Client, max_per_day: int) -> int:
    if max_per_day <= 0:
        return 0
    today = _now().date().isoformat()
    snap = _vesselapi_quota_ref(db).get()
    data = snap.to_dict() if snap.exists else {}
    if data.get("day") != today:
        return max_per_day
    used = int(data.get("calls") or 0)
    return max(0, max_per_day - used)


def _vesselapi_record_call(db: firestore.Client) -> None:
    today = _now().date().isoformat()
    ref = _vesselapi_quota_ref(db)
    snap = ref.get()
    data = snap.to_dict() if snap.exists else {}
    if data.get("day") != today:
        ref.set({"day": today, "calls": 1, "updated_at": _now()})
    else:
        ref.set(
            {"day": today, "calls": int(data.get("calls") or 0) + 1, "updated_at": _now()},
            merge=True,
        )


def _marinesia_due(db: firestore.Client, min_interval_minutes: int) -> bool:
    snap = _marinesia_quota_ref(db).get()
    if not snap.exists:
        return True
    data = snap.to_dict() or {}
    last = _parse_ts(data.get("last_call_at"))
    if last is None:
        return True
    return _now() - last >= timedelta(minutes=min_interval_minutes)


def _marinesia_record_call(db: firestore.Client) -> None:
    _marinesia_quota_ref(db).set({"last_call_at": _now()}, merge=True)


def _parse_iso_ts(ts_raw: Any) -> datetime | None:
    if not isinstance(ts_raw, str):
        return None
    try:
        return datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
    except ValueError:
        return None


def fetch_marinesia_position(
    api_key: str,
    mmsi: str,
    *,
    max_age_minutes: int,
) -> dict[str, Any] | None:
    """Single-MMSI latest location from Marinesia (free tier: 1 req/hour)."""
    url = f"https://api.marinesia.com/api/v1/vessel/{mmsi}/location/latest"
    response = requests.get(url, params={"key": api_key}, timeout=20)
    if response.status_code == 404:
        logger.info("Marinesia: no position for %s", mmsi)
        return None
    if response.status_code >= 400:
        logger.warning(
            "Marinesia error %s: %s", response.status_code, response.text[:300]
        )
        response.raise_for_status()

    payload = response.json()
    if payload.get("error"):
        logger.warning("Marinesia API error payload: %s", str(payload)[:300])
        return None

    row = payload.get("data") or {}
    sog = row.get("sog")
    if sog is None:
        return None
    if float(sog) >= 102.2:
        return None

    received_at = _parse_iso_ts(row.get("ts"))
    cutoff = _now() - timedelta(minutes=max_age_minutes)
    if received_at is not None and received_at < cutoff:
        logger.info(
            "Marinesia stale position for %s at %s — ignored",
            mmsi,
            received_at.isoformat(),
        )
        return None

    lat = row.get("lat")
    lon = row.get("lng")
    entry = {
        "mmsi": str(mmsi),
        "sog_knots": float(sog),
        "latitude": float(lat) if lat is not None else None,
        "longitude": float(lon) if lon is not None else None,
        "message_type": "Marinesia",
        "source": "marinesia",
        "received_at": (received_at or _now()).isoformat(),
    }
    logger.info("Got Marinesia for %s: %.2f kn", mmsi, entry["sog_knots"])
    return entry


def maybe_send_coverage_gap_alert(
    *,
    db: firestore.Client,
    cfg: dict[str, Any],
    vessel_name: str,
    position: dict[str, Any],
) -> bool:
    """
    If a secondary source has a fresh *moving* fix while aisstream missed this poll,
    ping Telegram (rate-limited) so we can investigate coverage.
    """
    speed_kmh = position["sog_knots"] * KNOTS_TO_KMH
    if speed_kmh < cfg["speed_threshold_kmh"]:
        return False

    ref = _coverage_gap_ref(db)
    snap = ref.get()
    data = snap.to_dict() if snap.exists else {}
    last = _parse_ts(data.get("last_alert_at"))
    if last is not None and _now() - last < timedelta(hours=cfg["coverage_gap_alert_hours"]):
        logger.info("Coverage-gap alert suppressed (last at %s)", last.isoformat())
        return False

    lat = position.get("latitude")
    lon = position.get("longitude")
    source = position.get("source", "secondary")
    lines = [
        f"🔎 Coverage gap: {vessel_name} looks moving on {source}, but aisstream missed it.",
        f"Speed: {speed_kmh:.1f} km/h",
        f"AIS report time: {position.get('received_at', 'unknown')}",
        "aisstream did not see this vessel on the latest poll — worth investigating together.",
    ]
    if lat is not None and lon is not None:
        lines.append(f"https://www.google.com/maps?q={lat},{lon}")

    send_telegram(cfg["telegram_bot_token"], cfg["telegram_chat_id"], "\n".join(lines))
    ref.set(
        {
            "last_alert_at": _now(),
            "last_source": source,
            "last_mmsi": position.get("mmsi"),
            "last_speed_kmh": speed_kmh,
        },
        merge=True,
    )
    return True


def fetch_vesselapi_positions(
    api_key: str,
    mmsis: list[str],
    *,
    max_age_minutes: int,
) -> dict[str, dict[str, Any]]:
    """
    REST lookup via VesselAPI (one batch call for all MMSIs).
    Returns normalized positions keyed by MMSI. Stale reports are dropped.
    """
    if not mmsis:
        return {}

    url = "https://api.vesselapi.com/v1/vessels/positions"
    params = {
        "filter.ids": ",".join(mmsis),
        "filter.idType": "mmsi",
        "pagination.limit": max(20, len(mmsis)),
    }
    response = requests.get(
        url,
        headers={"Authorization": f"Bearer {api_key}", "Accept": "application/json"},
        params=params,
        timeout=20,
    )
    if response.status_code == 404:
        logger.info("VesselAPI: no positions for %s", ",".join(mmsis))
        return {}
    if response.status_code >= 400:
        logger.warning(
            "VesselAPI error %s: %s", response.status_code, response.text[:300]
        )
        response.raise_for_status()

    payload = response.json()
    if isinstance(payload, dict) and "vesselPosition" in payload:
        rows = [payload["vesselPosition"]]
    elif isinstance(payload, dict) and "vesselPositions" in payload:
        rows = payload["vesselPositions"] or []
    elif isinstance(payload, list):
        rows = payload
    else:
        rows = (
            payload.get("data")
            or payload.get("vessels")
            or payload.get("positions")
            or []
        )

    found: dict[str, dict[str, Any]] = {}
    cutoff = _now() - timedelta(minutes=max_age_minutes)
    wanted = set(mmsis)

    for row in rows:
        mmsi = str(row.get("mmsi") or "")
        if not mmsi or mmsi not in wanted:
            continue
        sog = row.get("sog")
        if sog is None:
            continue
        if float(sog) >= 102.2:
            continue

        ts_raw = row.get("timestamp") or row.get("processed_timestamp")
        received_at = None
        if isinstance(ts_raw, str):
            try:
                received_at = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
            except ValueError:
                received_at = None
        if received_at is not None and received_at < cutoff:
            logger.info(
                "VesselAPI stale position for %s at %s — ignored",
                mmsi,
                received_at.isoformat(),
            )
            continue

        # Batch endpoint may return multiple reports; keep the newest
        existing = found.get(mmsi)
        if existing and received_at is not None:
            prev = existing.get("_received_at_dt")
            if prev is not None and received_at <= prev:
                continue

        lat = row.get("latitude")
        lon = row.get("longitude")
        entry = {
            "mmsi": mmsi,
            "sog_knots": float(sog),
            "latitude": float(lat) if lat is not None else None,
            "longitude": float(lon) if lon is not None else None,
            "message_type": "VesselAPI",
            "source": "vesselapi",
            "received_at": (received_at or _now()).isoformat(),
            "_received_at_dt": received_at,
        }
        found[mmsi] = entry
        logger.info("Got VesselAPI for %s: %.2f kn", mmsi, entry["sog_knots"])

    for entry in found.values():
        entry.pop("_received_at_dt", None)

    return found


def merge_positions(
    primary: dict[str, dict[str, Any]],
    secondary: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Prefer primary (live aisstream); fill gaps from secondary."""
    merged = dict(primary)
    for mmsi, pos in secondary.items():
        if mmsi not in merged:
            merged[mmsi] = pos
    return merged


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


def reverse_geocode_place(latitude: float, longitude: float) -> str | None:
    """
    Nearest settlement via OpenStreetMap Nominatim (free).
    Returns e.g. "Zeebrugge (Belgium)", or None on failure.
    Only called when sending a notification (~few times/day).
    """
    try:
        response = requests.get(
            "https://nominatim.openstreetmap.org/reverse",
            params={
                "lat": latitude,
                "lon": longitude,
                "format": "json",
                "addressdetails": 1,
                "zoom": 14,
            },
            headers={
                "User-Agent": "track-zuma-blue/1.0 (yacht AIS Telegram alerts)",
                "Accept-Language": "en",
            },
            timeout=10,
        )
        response.raise_for_status()
        data = response.json()
        address = data.get("address") or {}

        place = None
        for key in (
            "village",
            "town",
            "hamlet",
            "municipality",
            "suburb",
            "city_district",
            "quarter",
            "neighbourhood",
            "city",
            "county",
            "state",
        ):
            if address.get(key):
                place = address[key]
                break

        country = address.get("country")
        if place and country:
            return f"{place} ({country})"
        if place:
            return place
        if country:
            return country
        return None
    except Exception:
        logger.exception(
            "Reverse geocode failed for %.5f, %.5f", latitude, longitude
        )
        return None


def build_notification(
    *,
    event: str,
    vessel_name: str,
    speed_kmh: float,
    is_moving: bool,
    latitude: float | None,
    longitude: float | None,
) -> str:
    """
    event: "tracking" | "started" | "stopped"
    """
    place = None
    if latitude is not None and longitude is not None:
        place = reverse_geocode_place(latitude, longitude)

    if event == "tracking":
        status = "moving" if is_moving else "stopped"
        lines = [f"📡 Now tracking {vessel_name}."]
        if place:
            lines.append(f"Near {place}")
        lines.append(f"Currently {status} at {speed_kmh:.1f} km/h")
    elif event == "started":
        lines = [f"⛵ {vessel_name} has started moving."]
        if place:
            lines.append(f"Leaving {place}")
        lines.append(f"Speed: {speed_kmh:.1f} km/h")
    else:  # stopped
        lines = [f"⚓ {vessel_name} has stopped."]
        if place:
            lines.append(f"Near {place}")
        lines.append(f"Speed: {speed_kmh:.1f} km/h")

    if latitude is not None and longitude is not None:
        lines.append(f"https://www.google.com/maps?q={latitude},{longitude}")

    return "\n".join(lines)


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
    Returns (updated_doc, event_or_None) where event is
    "tracking" | "started" | "stopped".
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

    # First observation: establish baseline + send setup confirmation
    if confirmed is None:
        updated["is_moving"] = is_moving
        updated["pending_is_moving"] = None
        updated["pending_since"] = None
        updated["consecutive_ticks"] = 0
        logger.info("Bootstrapped state is_moving=%s speed=%.2f km/h", is_moving, speed_kmh)
        return updated, "tracking"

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

    logger.info("State flipped to is_moving=%s", is_moving)
    return updated, ("started" if is_moving else "stopped")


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
    latitude = position.get("latitude")
    longitude = position.get("longitude")

    updated, event = evaluate_state(
        doc=doc,
        is_moving=is_moving,
        speed_kmh=speed_kmh,
        latitude=latitude,
        longitude=longitude,
        sustain_minutes=cfg["sustain_minutes"],
        now=now,
    )
    updated["last_poll_at"] = now
    updated["last_poll_status"] = "ok"
    updated["last_sog_knots"] = position["sog_knots"]
    updated["last_message_type"] = position["message_type"]
    updated["last_source"] = position.get("source", "unknown")
    updated["vessel_name"] = name
    updated["mmsi"] = mmsi

    notification = None
    if event:
        notification = build_notification(
            event=event,
            vessel_name=name,
            speed_kmh=speed_kmh,
            is_moving=is_moving,
            latitude=latitude,
            longitude=longitude,
        )
        # Persist human place label when we resolved one
        for line in notification.splitlines():
            if line.startswith("Leaving ") or line.startswith("Near "):
                updated["last_place"] = line.split(" ", 1)[1]
                break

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
        "event": event,
        "last_place": updated.get("last_place"),
        "latitude": latitude,
        "longitude": longitude,
    }


def run_check() -> dict[str, Any]:
    cfg = _cfg()
    vessels = cfg["vessels"]
    now = _now()
    mmsis = [v["mmsi"] for v in vessels]
    fallback_mmsi = cfg["fallback_mmsi"]
    vessel_names = {v["mmsi"]: v["name"] for v in vessels}

    db = firestore.Client()
    boxes = _default_bounding_boxes() + _boxes_from_last_positions(db, mmsis)

    # 1) Primary: aisstream every poll (all configured vessels)
    positions = asyncio.run(
        fetch_latest_ais_positions(
            cfg["ais_api_key"],
            mmsis,
            cfg["ais_listen_seconds"],
            bounding_boxes=boxes,
        )
    )
    for pos in positions.values():
        pos.setdefault("source", "aisstream")

    sources_used = ["aisstream"]
    cascade: dict[str, Any] = {
        "fallback_mmsi": fallback_mmsi,
        "aisstream_hit": fallback_mmsi in positions,
        "marinesia": None,
        "vesselapi": None,
        "coverage_gap_alert": False,
    }

    # 2) If ZUMA BLUE (fallback MMSI) missed on aisstream → Marinesia ≤1/hour
    if fallback_mmsi not in positions and cfg["marinesia_api_key"]:
        if not _marinesia_due(db, cfg["marinesia_min_interval_minutes"]):
            cascade["marinesia"] = "skipped_interval"
        else:
            try:
                pos = fetch_marinesia_position(
                    cfg["marinesia_api_key"],
                    fallback_mmsi,
                    max_age_minutes=cfg["max_position_age_minutes"],
                )
                _marinesia_record_call(db)
                sources_used.append("marinesia")
                if pos:
                    positions[fallback_mmsi] = pos
                    cascade["marinesia"] = "found"
                    if maybe_send_coverage_gap_alert(
                        db=db,
                        cfg=cfg,
                        vessel_name=vessel_names.get(fallback_mmsi, fallback_mmsi),
                        position=pos,
                    ):
                        cascade["coverage_gap_alert"] = True
                else:
                    cascade["marinesia"] = "no_fresh_position"
            except Exception:
                logger.exception("Marinesia fallback failed")
                cascade["marinesia"] = "error"
    elif fallback_mmsi not in positions and not cfg["marinesia_api_key"]:
        cascade["marinesia"] = "no_api_key"

    # 3) If still missing → VesselAPI ≤4/day (fallback MMSI only)
    if fallback_mmsi not in positions and cfg["vesselapi_api_key"]:
        remaining = _vesselapi_budget_remaining(db, cfg["vesselapi_max_calls_per_day"])
        if remaining <= 0:
            cascade["vesselapi"] = "quota_exhausted"
        else:
            try:
                secondary = fetch_vesselapi_positions(
                    cfg["vesselapi_api_key"],
                    [fallback_mmsi],
                    max_age_minutes=cfg["max_position_age_minutes"],
                )
                _vesselapi_record_call(db)
                sources_used.append("vesselapi")
                pos = secondary.get(fallback_mmsi)
                if pos:
                    positions[fallback_mmsi] = pos
                    cascade["vesselapi"] = "found"
                    if maybe_send_coverage_gap_alert(
                        db=db,
                        cfg=cfg,
                        vessel_name=vessel_names.get(fallback_mmsi, fallback_mmsi),
                        position=pos,
                    ):
                        cascade["coverage_gap_alert"] = True
                else:
                    cascade["vesselapi"] = "no_fresh_position"
            except Exception:
                logger.exception("VesselAPI fallback failed")
                cascade["vesselapi"] = "error"
    elif fallback_mmsi not in positions and not cfg["vesselapi_api_key"]:
        cascade["vesselapi"] = "no_api_key"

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

    return {
        "status": "ok",
        "checked_at": now.isoformat(),
        "sources_used": sources_used,
        "cascade": cascade,
        "vessels": results,
    }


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
