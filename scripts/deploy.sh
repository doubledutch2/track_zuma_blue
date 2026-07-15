#!/usr/bin/env bash
# Deploy track-zuma-blue to Google Cloud (Cloud Functions gen2 + Firestore + Scheduler).
# Usage:
#   1. Copy .env.example → .env and fill values (including TELEGRAM_CHAT_ID)
#   2. ./scripts/deploy.sh

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [[ -f "$ROOT/.env" ]]; then
  # shellcheck disable=SC1091
  set -a
  source "$ROOT/.env"
  set +a
fi

: "${GCP_PROJECT_ID:?Set GCP_PROJECT_ID in .env}"
: "${GCP_REGION:=europe-west1}"
: "${VESSELS:=235100165:ZUMA BLUE}"
: "${SPEED_THRESHOLD_KMH:=1.0}"
: "${SUSTAIN_MINUTES:=5}"
: "${AIS_LISTEN_SECONDS:=55}"
: "${AISSTREAM_API_KEY:?Set AISSTREAM_API_KEY in .env}"
: "${TELEGRAM_BOT_TOKEN:?Set TELEGRAM_BOT_TOKEN in .env}"
: "${TELEGRAM_CHAT_ID:?Set TELEGRAM_CHAT_ID in .env (message your bot, then run scripts/get_telegram_chat_id.sh)}"

export CLOUDSDK_CORE_DISABLE_PROMPTS=1
export PYENV_VERSION="${PYENV_VERSION:-3.11.9}"

FUNCTION_NAME="track-zuma-blue"
SCHEDULER_JOB="track-zuma-blue-every-5min"
SA_NAME="track-zuma-blue-scheduler"
SA_EMAIL="${SA_NAME}@${GCP_PROJECT_ID}.iam.gserviceaccount.com"

echo "==> Using project: ${GCP_PROJECT_ID} (region: ${GCP_REGION})"
gcloud config set project "${GCP_PROJECT_ID}"

echo "==> Enabling required APIs"
gcloud services enable \
  cloudfunctions.googleapis.com \
  run.googleapis.com \
  cloudbuild.googleapis.com \
  cloudscheduler.googleapis.com \
  firestore.googleapis.com \
  artifactregistry.googleapis.com \
  eventarc.googleapis.com \
  --project="${GCP_PROJECT_ID}"

echo "==> Ensuring Firestore database exists (Native mode)"
if ! gcloud firestore databases describe --database="(default)" --project="${GCP_PROJECT_ID}" >/dev/null 2>&1; then
  gcloud firestore databases create \
    --location="${GCP_REGION}" \
    --type=firestore-native \
    --project="${GCP_PROJECT_ID}"
else
  echo "    Firestore already exists"
fi

echo "==> Ensuring scheduler service account exists"
if ! gcloud iam service-accounts describe "${SA_EMAIL}" --project="${GCP_PROJECT_ID}" >/dev/null 2>&1; then
  gcloud iam service-accounts create "${SA_NAME}" \
    --display-name="Track Zuma Blue Scheduler" \
    --project="${GCP_PROJECT_ID}"
fi

echo "==> Deploying Cloud Function (gen2)"
# Use env-vars-file so VESSELS can contain commas (gcloud --set-env-vars cannot)
ENV_FILE="$(mktemp)"
trap 'rm -f "${ENV_FILE}"' EXIT
cat > "${ENV_FILE}" <<EOF
VESSELS: "${VESSELS}"
SPEED_THRESHOLD_KMH: "${SPEED_THRESHOLD_KMH}"
SUSTAIN_MINUTES: "${SUSTAIN_MINUTES}"
AIS_LISTEN_SECONDS: "${AIS_LISTEN_SECONDS}"
AISSTREAM_API_KEY: "${AISSTREAM_API_KEY}"
VESSELAPI_API_KEY: "${VESSELAPI_API_KEY:-}"
VESSELAPI_MAX_CALLS_PER_DAY: "${VESSELAPI_MAX_CALLS_PER_DAY:-4}"
MARINESIA_API_KEY: "${MARINESIA_API_KEY:-}"
MARINESIA_MIN_INTERVAL_MINUTES: "${MARINESIA_MIN_INTERVAL_MINUTES:-60}"
FALLBACK_MMSI: "${FALLBACK_MMSI:-235100165}"
MAX_POSITION_AGE_MINUTES: "${MAX_POSITION_AGE_MINUTES:-120}"
COVERAGE_GAP_ALERT_HOURS: "${COVERAGE_GAP_ALERT_HOURS:-6}"
TELEGRAM_BOT_TOKEN: "${TELEGRAM_BOT_TOKEN}"
TELEGRAM_CHAT_ID: "${TELEGRAM_CHAT_ID}"
EOF

gcloud functions deploy "${FUNCTION_NAME}" \
  --gen2 \
  --runtime=python312 \
  --region="${GCP_REGION}" \
  --source="${ROOT}/function" \
  --entry-point=monitor_boat \
  --trigger-http \
  --no-allow-unauthenticated \
  --memory=256Mi \
  --timeout=120s \
  --max-instances=1 \
  --project="${GCP_PROJECT_ID}" \
  --env-vars-file="${ENV_FILE}"

FUNCTION_URI="$(gcloud functions describe "${FUNCTION_NAME}" \
  --gen2 \
  --region="${GCP_REGION}" \
  --project="${GCP_PROJECT_ID}" \
  --format='value(serviceConfig.uri)')"

echo "==> Granting Cloud Run invoker to scheduler SA"
gcloud run services add-iam-policy-binding "${FUNCTION_NAME}" \
  --region="${GCP_REGION}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.invoker" \
  --project="${GCP_PROJECT_ID}"

echo "==> Creating / updating Cloud Scheduler job (every 5 minutes)"
if gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
  --location="${GCP_REGION}" \
  --project="${GCP_PROJECT_ID}" >/dev/null 2>&1; then
  gcloud scheduler jobs update http "${SCHEDULER_JOB}" \
    --location="${GCP_REGION}" \
    --schedule="*/5 * * * *" \
    --uri="${FUNCTION_URI}" \
    --http-method=POST \
    --oidc-service-account-email="${SA_EMAIL}" \
    --oidc-token-audience="${FUNCTION_URI}" \
    --time-zone="UTC" \
    --project="${GCP_PROJECT_ID}"
else
  gcloud scheduler jobs create http "${SCHEDULER_JOB}" \
    --location="${GCP_REGION}" \
    --schedule="*/5 * * * *" \
    --uri="${FUNCTION_URI}" \
    --http-method=POST \
    --oidc-service-account-email="${SA_EMAIL}" \
    --oidc-token-audience="${FUNCTION_URI}" \
    --time-zone="UTC" \
    --project="${GCP_PROJECT_ID}"
fi

echo ""
echo "Deploy complete."
echo "  Function: ${FUNCTION_URI}"
echo "  Scheduler: ${SCHEDULER_JOB} (*/5 * * * * UTC)"
echo ""
echo "Manual test:"
echo "  gcloud scheduler jobs run ${SCHEDULER_JOB} --location=${GCP_REGION} --project=${GCP_PROJECT_ID}"
echo "  # or authenticated curl via:"
echo "  gcloud functions call ${FUNCTION_NAME} --gen2 --region=${GCP_REGION} --project=${GCP_PROJECT_ID}"
