#!/usr/bin/env bash
set -euo pipefail

# ──────────────────────────────────────────────────────────────────────────────
# Config (override via env vars)
# ──────────────────────────────────────────────────────────────────────────────
COMPOSE="${COMPOSE:-docker compose}"
API_URL="${API_URL:-http://localhost:8000}"
KAFKA_UI_URL="${KAFKA_UI_URL:-http://localhost:8080}"

# Hyphenated topic to avoid metrics name collisions
TOPIC="${TOPIC:-siem-raw}"

# You asked to use 9094
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9094}"

# Windows
BASELINE_WINDOW_HOURS="${BASELINE_WINDOW_HOURS:-1}"
REPORT_WINDOW_HOURS="${REPORT_WINDOW_HOURS:-6}"

# Retrieval size
K="${K:-24}"

# New docs to wait for before proceeding
TARGET_NEW_DOCS="${TARGET_NEW_DOCS:-50}"

# Reports directory
OUT_DIR="${OUT_DIR:-./reports}"

# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────
log(){ printf "\n\033[1;36m[%s]\033[0m %s\n" "$(date +'%H:%M:%S')" "$*"; }
pause(){ read -rp $'\n↳ Press \e[1mEnter\e[0m to continue… '; }
need_cmd(){ command -v "$1" >/dev/null 2>&1 || { echo "ERROR: '$1' not found. Please install it."; exit 1; } }

wait_for_kafka(){
  log "Waiting for Kafka to be responsive on $KAFKA_BOOTSTRAP …"
  for i in {1..60}; do
    if $COMPOSE exec -T kafka bash -lc "kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP --list >/dev/null 2>&1"; then
      log "Kafka is up."
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Kafka did not become ready in time." >&2
  exit 1
}

ensure_topic(){
  local topic="$1"
  log "Ensuring topic '$topic' exists (bootstrap $KAFKA_BOOTSTRAP)…"
  $COMPOSE exec -T kafka bash -lc "kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP --create --topic '$topic' --partitions 1 --replication-factor 1 --if-not-exists || true"
}

wait_http_ok(){
  local url="$1"
  log "Polling $url ..."
  for i in {1..60}; do
    if curl -fsS "$url" >/dev/null; then
      log "OK: $url"
      return 0
    fi
    sleep 2
  done
  echo "ERROR: $url did not become healthy in time." >&2
  exit 1
}

stats_count(){
  curl -s "$API_URL/stats" | jq -r '.count // .count_estimate // 0'
}

save_md(){
  local query="$1"
  local window="$2"
  local file="$3"
  local extra_flags="${4:-}"
  curl -sG "$API_URL/ask" \
    --data-urlencode "q=$query" \
    --data-urlencode "since_hours=$window" \
    --data-urlencode "k=$K" \
    $extra_flags \
  | jq -r '.markdown' > "$file"
  log "Wrote $(realpath "$file")"
}

stop_producer(){
  log "Stopping producer (to prevent further AOAI costs via listener)…"
  $COMPOSE stop log-producer >/dev/null 2>&1 || true
  $COMPOSE rm -f  log-producer >/dev/null 2>&1 || true
  log "Producer stopped."
}

stop_listener(){
  log "Stopping log-listener (no more AOAI calls)…"
  $COMPOSE stop log-listener >/dev/null 2>&1 || true
  log "Listener stopped."
}

destroy_project(){
  log "Destroying project: containers, networks, images (local), and volumes…"
  $COMPOSE down -v --remove-orphans --rmi local || true
  log "Removing local Chroma data dir ./chroma_data and reports dir $OUT_DIR …"
  rm -rf ./chroma_data "$OUT_DIR" || true
  log "Global Docker prune (ALL unused images/containers/networks/volumes on this machine)…"
  docker system prune -af --volumes || true
  log "Cleanup complete."
}

# ──────────────────────────────────────────────────────────────────────────────
# Pre-flight
# ──────────────────────────────────────────────────────────────────────────────
need_cmd curl
need_cmd jq
mkdir -p "$OUT_DIR"

# ──────────────────────────────────────────────────────────────────────────────
# 1) Bring up Kafka + Kafka UI
# ──────────────────────────────────────────────────────────────────────────────
log "Starting Kafka (KRaft) + Kafka UI…"
$COMPOSE up -d --build kafka kafka-ui
wait_for_kafka
ensure_topic "$TOPIC"
log "Kafka UI is at: $KAFKA_UI_URL"
pause

# ──────────────────────────────────────────────────────────────────────────────
# 2) Start log-listener + query-api
# ──────────────────────────────────────────────────────────────────────────────
log "Starting log-listener + query-api…"
$COMPOSE up -d --build log-listener query-api
wait_http_ok "$API_URL/health"
BASELINE_COUNT="$(stats_count)"
log "Baseline vector count: $BASELINE_COUNT"
pause

# ──────────────────────────────────────────────────────────────────────────────
# 3) Baseline report (expect none in a short window)
# ──────────────────────────────────────────────────────────────────────────────
log "Creating baseline report (window=${BASELINE_WINDOW_HOURS}h, noteworthy=true)…"
BASELINE_FILE="$OUT_DIR/00_baseline_no_incidents.md"
save_md "Are there any noteworthy security incidents?" "$BASELINE_WINDOW_HOURS" "$BASELINE_FILE" \
  "--data-urlencode noteworthy=true"
log "Open Kafka UI to show the recent (likely empty) window: $KAFKA_UI_URL"
pause

# ──────────────────────────────────────────────────────────────────────────────
# 4) Turn on producer (profile=demo) and ingest
# ──────────────────────────────────────────────────────────────────────────────
log "Enabling producer…"
$COMPOSE --profile demo up -d --build log-producer
log "Producer started. You can show messages arriving in Kafka UI: $KAFKA_UI_URL"
pause

log "Waiting for ingestion (~${TARGET_NEW_DOCS} new docs or timeout 60s)…"
START_COUNT="$(stats_count)"
log "Count before producer: $START_COUNT"
deadline=$(( $(date +%s) + 60 ))
while :; do
  NOW_COUNT="$(stats_count)"
  NEW=$(( NOW_COUNT - START_COUNT ))
  log "Current count: $NOW_COUNT (+$NEW)"
  if [ "$NEW" -ge "$TARGET_NEW_DOCS" ]; then
    break
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    log "Timeout reached; proceeding with whatever has ingested."
    break
  fi
  sleep 2
done
pause

# ──────────────────────────────────────────────────────────────────────────────
# 5) STOP PRODUCER BEFORE GENERATING REPORTS
# ──────────────────────────────────────────────────────────────────────────────
stop_producer
pause

# ──────────────────────────────────────────────────────────────────────────────
# 6) Manager report (executive summary)
# ──────────────────────────────────────────────────────────────────────────────
log "Generating Manager (Executive) Report…"
MANAGER_Q="Give an executive summary of HIGH or CRITICAL security incidents in the last ${REPORT_WINDOW_HOURS} hours. Include: counts by source, top affected hosts, 3 key risks, and 3 recommended actions. Be concise and non-technical."
MANAGER_FILE="$OUT_DIR/01_manager_report.md"
save_md "$MANAGER_Q" "$REPORT_WINDOW_HOURS" "$MANAGER_FILE" \
  "--data-urlencode noteworthy=true"
log "Manager report ready: $(realpath "$MANAGER_FILE")"
pause

# ──────────────────────────────────────────────────────────────────────────────
# 7) Investigator report (deep-dive)
# ──────────────────────────────────────────────────────────────────────────────
log "Generating Investigator Report…"
INVEST_Q="Create an investigation brief for HIGH/CRITICAL incidents in the last ${REPORT_WINDOW_HOURS} hours. Provide: prioritized incident list with [S#], grouped by user and IP; timestamps; suspected tactics; anomalous entities; and next-step checklists (what to query/contain/notify). Use short bullet points and include direct quotes with [S#]."
INVEST_FILE="$OUT_DIR/02_investigation_report.md"
save_md "$INVEST_Q" "$REPORT_WINDOW_HOURS" "$INVEST_FILE" \
  "--data-urlencode noteworthy=true"
log "Investigator report ready: $(realpath "$INVEST_FILE")"
pause

# ──────────────────────────────────────────────────────────────────────────────
# 8) Offer to stop the listener as well
# ──────────────────────────────────────────────────────────────────────────────
read -rp $'\nStop the log-listener as well to avoid any AOAI calls? [y/N] ' ANS || true
if [[ "${ANS:-N}" =~ ^[Yy]$ ]]; then
  stop_listener
fi

# ──────────────────────────────────────────────────────────────────────────────
# 9) Offer to DESTROY everything (includes deleting reports and full Docker prune)
# ──────────────────────────────────────────────────────────────────────────────
read -rp $'\nDestroy all project containers/images/volumes and delete ./chroma_data AND '"$OUT_DIR"'? (This will also run `docker system prune -af --volumes`.) [y/N] ' ANS2 || true
if [[ "${ANS2:-N}" =~ ^[Yy]$ ]]; then
  destroy_project
fi

log "Demo complete ✅"
echo "Kafka UI: $KAFKA_UI_URL"
echo "Reports:"
echo "  - $MANAGER_FILE"
echo "  - $INVEST_FILE"