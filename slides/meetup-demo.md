---
title: "SIEM Logs Q&A PoC — Meetup Demo"
subtitle: "Kafka → Azure OpenAI → Chroma → FastAPI"
author: "<your name>"
date: "<meetup date>"
---

# Welcome

- Goal: demo a tiny SIEM logs Q&A pipeline
- Focus: ingestion → embeddings → retrieval → LLM answers
- Output: manager and investigator markdown reports
- Time: 15–25 minutes, including Q&A

---

# Why This PoC

- Centralize noisy SIEM-like events into a searchable vector store
- Ask natural questions and get cited summaries
- Keep costs predictable by batching + short demo windows
- Simple, containerized setup for meetups and PoCs

---

# Architecture (High Level)

```
[SIEM Sources] → [Kafka: siem-raw] → [log-listener]
                               │ normalize / build semantic text
                               │ embeddings (Azure OpenAI)
                               v
                           [Chroma (vectors + metadata)]
                                    ^
                                    |
                             [query-api (FastAPI)]
                 Q → embed → filter by time → retrieve → LLM answer
```

---

# Components

- log-producer: synthetic events into Kafka (for demo)
- log-listener: consumes → batches → embeddings → upserts to Chroma
- query-api: `/ask` endpoint returns answer + highlights + sources
- Kafka UI: quick visibility into topic and messages

---

# Prereqs

- Docker & Docker Compose
- Azure OpenAI resource (endpoint + key)
  - Embeddings deployment (e.g., `text-embedding-3-large`)
  - Chat deployment (e.g., `gpt-4o-mini-chat`)
- Outbound network access to AOAI endpoint

---

# Configure Env (.env)

```
cp .env.example .env
# Edit .env:
AZURE_OPENAI_ENDPOINT=https://<your-endpoint>
AZURE_OPENAI_API_KEY=<your-key>
AZURE_OPENAI_API_VERSION=2024-10-21
AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT=text-embedding-3-large
AZURE_OPENAI_CHAT_DEPLOYMENT=gpt-4o-mini-chat
```

Notes:
- Keep deployment names exact; 404s usually mean a mismatch.

---

# Recommended Flow (Script)

```
chmod +x ./demo_siem_rag.sh
./demo_siem_rag.sh
```

What it does:
- Starts Kafka + UI, listener, and API in the right order
- Shows baseline query (likely no incidents)
- Starts producer briefly to ingest synthetic events
- Stops producer before reporting (cost control)
- Generates Manager and Investigator reports to ./reports

---

# Manual Flow (If Needed)

1) Bring up Kafka + UI
```
docker compose up -d --build kafka kafka-ui
```
2) Start listener + API
```
docker compose up -d --build log-listener query-api
curl http://localhost:8000/health
```
3) Baseline query (likely empty)
```
curl -sG 'http://localhost:8000/ask' \
  --data-urlencode 'q=Any noteworthy incidents?' \
  --data-urlencode 'since_hours=1' \
  --data-urlencode 'k=8' \
  --data-urlencode 'noteworthy=true' | jq -r '.markdown'
```

---

# Turn On Demo Data

```
docker compose --profile demo up -d --build log-producer
docker logs -f log-listener   # watch for: Upserted ... log vectors.
```

Notes:
- Stop the producer before generating reports to avoid extra AOAI calls.

---

# Stop Producer (Cost Control)

```
docker compose stop log-producer
docker compose rm -f log-producer
```

Now the listener won’t call AOAI for new messages.

---

# Generate Reports

Manager (executive):
```
curl -sG 'http://localhost:8000/ask' \
  --data-urlencode 'q=Executive summary of HIGH/CRITICAL incidents in last 6h. Include counts by source, top hosts, 3 risks, 3 actions. Be concise.' \
  --data-urlencode 'since_hours=6' \
  --data-urlencode 'k=24' \
  --data-urlencode 'noteworthy=true' | jq -r '.markdown' > reports/01_manager_report.md
```

Investigator (deep dive):
```
curl -sG 'http://localhost:8000/ask' \
  --data-urlencode 'q=Investigation brief for HIGH/CRITICAL last 6h: prioritized list with [S#], group by user/IP, timestamps, suspected tactics, anomalies, next-step checklists. Include short quotes with [S#].' \
  --data-urlencode 'since_hours=6' \
  --data-urlencode 'k=24' \
  --data-urlencode 'noteworthy=true' | jq -r '.markdown' > reports/02_investigation_report.md
```

---

# Live Demo Tips

- Show Kafka UI at http://localhost:8080 while ingesting
- Use `curl $API_URL/stats` to show vector count changes
- Open generated markdown reports live
- Keep retrieval size `k` sane (8–24) for responsiveness

---

# Query API (Cheatsheet)

- Endpoint: `GET/POST /ask`
- Params:
  - `q` (required), `since_hours` (default 48)
  - `k` (default 8), `env`, `severity`
  - `noteworthy=true` to bias high/critical + core sources

Examples:
```
curl -sG 'http://localhost:8000/ask' \
  --data-urlencode 'q=Provide a concise incident summary with bullets and short quotes' \
  --data-urlencode 'since_hours=48' \
  --data-urlencode 'k=24' \
  --data-urlencode 'noteworthy=true' | jq -r '.markdown'
```

---

# Troubleshooting

- 401/403 from AOAI → check key/RBAC/network
- 404 from AOAI → wrong deployment name/endpoint
- 429 (rate/quota) → reduce batch/producer rate
- No results → increase `since_hours`, ensure ingestion
- Health: `GET /health`, Stats: `GET /stats`

---

# Data & Reset

- Chroma data: `./chroma_data/` (safe to delete to reset)
- Stop everything: `docker compose down`
- Full wipe: `docker compose down -v --remove-orphans --rmi local` + remove `./chroma_data`

---

# Security Notes

- Redact PII before embedding; keep identifiers in metadata
- Add retention policy via metadata filters (`ts`/`day`)
- Consider a raw `/search` endpoint for investigator drill-downs

---

# Costs & Limits

- AOAI costs from embeddings + chat only
- Demo script stops producer before reports
- Adjust `K`, `since_hours`, and batch size if needed

---

# Roadmap Ideas

- Real SIEM sources → Kafka
- Richer schemas and detection signals
- Access controls and auditing
- Dashboards and drill-down UI

---

# Wrap-up

- Small, practical SIEM Q&A PoC
- Clear demo script and API
- Ask me for the repo link and reports

---

# Q&A

- Happy to dig into details!

