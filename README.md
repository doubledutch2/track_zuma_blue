# Track Zuma Blue

Free-tier Google Cloud monitor that polls [aisstream.io](https://aisstream.io/) every 5 minutes and sends a **Telegram** notification when a vessel **starts** or **stops** moving (≥ 1 km/h sustained for 5 minutes).

Built to track the sailing yacht **ZUMA BLUE** (MMSI `235100165`). Supports multiple vessels via config.

## Architecture

```
Cloud Scheduler (every 5 min)
        │  OIDC-authenticated HTTP POST
        ▼
Cloud Function (Python) ──WebSocket──► aisstream.io
        │
        ├── read/write ──► Firestore (vessel_state)
        └── on confirmed change ──► Telegram Bot API
```

aisstream has no free REST “latest position” API, so the function opens a short-lived WebSocket (~60s), listens over a regional bounding box (English Channel / North Sea / Benelux), filters for configured MMSIs client-side, then exits. That stays inside the Cloud Functions free tier.

## Stack

| Component | Service | Notes |
| --- | --- | --- |
| AIS data | [aisstream.io](https://aisstream.io/) | Free WebSocket API |
| Logic | Cloud Functions (2nd gen) | Python 3.12 |
| State | Firestore (Native) | Last speed / moving state |
| Trigger | Cloud Scheduler | `*/5 * * * *` |
| Alerts | Telegram Bot API | Start / stop / first-sighting |

## Repository layout

```
function/           Cloud Function source (main.py, requirements.txt)
scripts/deploy.sh   One-shot GCP deploy (APIs, Firestore, function, scheduler)
scripts/get_telegram_chat_id.sh
scripts/test_ais.sh
.env.example        Template for secrets / config
```

## Setup

### 1. Prerequisites

- Google Cloud account + `gcloud` CLI (`gcloud auth login`)
- Free [aisstream.io](https://aisstream.io/) API key
- Telegram bot token from [@BotFather](https://t.me/BotFather)

### 2. Configure

```bash
cp .env.example .env
chmod +x scripts/*.sh
```

Edit `.env`:

| Variable | Purpose |
| --- | --- |
| `GCP_PROJECT_ID` | Your GCP project (e.g. `track-zuma-blue`) |
| `GCP_REGION` | Default `europe-west1` |
| `VESSELS` | Comma-separated `MMSI:Name` list |
| `SPEED_THRESHOLD_KMH` | Default `1.0` |
| `SUSTAIN_MINUTES` | Default `5` |
| `AISSTREAM_API_KEY` | aisstream API key |
| `TELEGRAM_BOT_TOKEN` | BotFather token |
| `TELEGRAM_CHAT_ID` | Your chat id (see below) |

Example:

```bash
VESSELS="235100165:ZUMA BLUE,244110431:Helena Cristina"
```

### 3. Telegram chat ID

1. Open Telegram → your bot → **Start** / send `hi`
2. Run:

```bash
./scripts/get_telegram_chat_id.sh
```

3. Put the printed value into `.env` as `TELEGRAM_CHAT_ID`

### 4. Deploy

```bash
./scripts/deploy.sh
```

This will:

1. Enable required APIs
2. Create a Firestore Native database if missing
3. Deploy private HTTPS Cloud Function `track-zuma-blue`
4. Create scheduler job `track-zuma-blue-every-5min` with OIDC auth

### 5. Manual test

```bash
gcloud scheduler jobs run track-zuma-blue-every-5min \
  --location=europe-west1 \
  --project=YOUR_PROJECT_ID

gcloud functions logs read track-zuma-blue \
  --gen2 \
  --region=europe-west1 \
  --project=YOUR_PROJECT_ID \
  --limit=50
```

## AIS data sources

Cascade (keeps free-tier quotas safe):

1. **aisstream.io** every 5 minutes (all vessels in `VESSELS`)
2. If **ZUMA BLUE** (`FALLBACK_MMSI`) is missing → **Marinesia** at most once per hour
3. If still missing → **VesselAPI** at most 4 times per day
4. If a secondary source has a **fresh moving** fix while aisstream missed it → Telegram “coverage gap” alert (rate-limited)

Stale secondary reports (older than `MAX_POSITION_AGE_MINUTES`, default 2 hours) are ignored — Marinesia can return old positions that still look “moving”.

| Source | Role | Free limit |
| --- | --- | --- |
| aisstream | Primary | Unlimited for this workload |
| Marinesia | Hourly ZUMA BLUE fallback | 1 req/hour |
| VesselAPI | Sparse ZUMA BLUE fallback | ~150 calls/month |

Do **not** scrape MarineTraffic public pages.

## Motion detection

| Firestore field | Meaning |
| --- | --- |
| `is_moving` | Confirmed state (drives start/stop alerts) |
| `pending_is_moving` / `pending_since` | Candidate flip during the sustain window |
| `last_speed_kmh` | Latest observed speed |
| `last_poll_status` | `ok` or `no_ais_message` |

Rules:

- Speed ≥ threshold ⇒ “moving”
- Confirmed state flips only after the new condition has been observed for ≥ `SUSTAIN_MINUTES`
- First AIS sighting sends a one-time **“Now tracking…”** Telegram so setup can be verified
- If no AIS message arrives in the listen window, state is left unchanged (no false “stopped” alert)

## AIS coverage note

MarineTraffic and similar sites often have denser receiver networks (and satellite AIS) than the free aisstream terrestrial feed. A vessel can appear on MarineTraffic while this poller still returns `no_ais_message`. When the boat is in range of the free feed, alerts work normally.

## Cost

Designed for GCP Always Free limits:

| Service | This workload | Free allowance |
| --- | --- | --- |
| Cloud Functions / Cloud Run | ~8,640 invocations / month | 2M invocations |
| Cloud Scheduler | 1 job | 3 jobs |
| Firestore | ~288 reads + writes / day | 50k reads / 20k writes / day |

Keep `max-instances=1` and avoid other billable resources in the project.

## Security

- `.env` and `Parameters.md` are gitignored — never commit tokens
- The function requires authentication; only Cloud Scheduler (OIDC) can invoke it
- Rotate Telegram / aisstream keys if they were ever shared in chat or screenshots
