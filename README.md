# SIEM Logs Q&A PoC  
**Kafka → Azure OpenAI (Embeddings/Chat) → Chroma → FastAPI**

A tiny, containerized pipeline that ingests SIEM-like events from Kafka, embeds them with **Azure OpenAI**, stores vectors in **Chroma**, and serves a **Q&A API** so you can ask things like: *“Were there any noteworthy incidents in the last 2 days?”*

---

## Overview

```
[SIEM Sources] → [Kafka topic: siem.raw] → [log-listener]
                                   │  normalize / build semantic text
                                   │  batch → Azure OpenAI embeddings
                                   v
                               [Chroma (vectors + metadata)]
                                        ^
                                        |
                                 [query-api (FastAPI)]
                     Q → embed → filter by time → retrieve → LLM answer
```

- **log-producer**: emits synthetic SIEM events into Kafka (for demo).
- **log-listener**: consumes events, batches → embeddings → upserts to Chroma.
- **query-api**: HTTP endpoint to ask questions; returns **Answer**, **Highlights**, **Sources**.

---

## Prerequisites

- Docker & Docker Compose
- Azure OpenAI resource (endpoint + key) with:
  - **Embeddings** deployment (e.g., `text-embedding-3-large`)
  - **Chat** deployment (e.g., `gpt-4o-mini`)
- Outbound access to your Azure OpenAI endpoint (public or via your network config)

---

## Project Layout

```
siem-rag-poc/
├─ docker-compose.yml
├─ .env.example         # copy to .env and fill in Azure OpenAI values
├─ chroma_data/         # created at runtime (persisted vectors)
├─ app/
│  ├─ log_producer/
│  │  ├─ Dockerfile
│  │  ├─ requirements.txt
│  │  └─ main.py
│  ├─ log_listener/
│  │  ├─ Dockerfile
│  │  ├─ requirements.txt
│  │  └─ main.py
│  └─ query_api/
│     ├─ Dockerfile
│     ├─ requirements.txt
│     └─ main.py
```

---

## Quickstart

1) **Clone** this project and create your environment file:
```bash
cp .env.example .env
```

2) **Edit `.env`** with your Azure OpenAI details:
```
AZURE_OPENAI_ENDPOINT=https://<your-endpoint>
AZURE_OPENAI_API_KEY=<your-key>
AZURE_OPENAI_API_VERSION=2024-10-21
AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT=text-embedding-3-large
AZURE_OPENAI_CHAT_DEPLOYMENT=gpt-4o-mini-chat
```

3) **Start the stack**:
```bash
docker-compose up -d --build
```

4) (Optional) **Open Kafka UI**: http://localhost:8080  
   Topic `siem.raw` will appear as events are produced.

5) **Ask the API** for the last 48 hours:
```bash
curl "http://localhost:8000/ask?q=were there any noteworthy incidents in the last 2 days?&since_hours=48&k=8"
```

You’ll get JSON like:
```json
{
  "markdown": "## Answer\n- ...\n\n## Highlights\n- \"...\" [S1]\n\n## Sources\n- [S1] 2025-08-18 web-01 auth (sev=high) event_id=..."
}
```

---

## Services

### Kafka
- Single-node broker (KRaft) exposed internally as `kafka:9092`.
- UI at **http://localhost:8080**.

### log-producer (demo)
- Emits synthetic SIEM events to `siem.raw`.
- Config (in `docker-compose.yml`):
  - `PRODUCE_RATE` (events/sec, default `30`)
  - `PRODUCE_DURATION_SEC` (`0` to run forever; default `300` seconds)

### log-listener
- Consumes `siem.raw`, creates semantic text per event, batches embeddings, upserts to Chroma.
- Persists vectors to `./chroma_data` (mounted at `/data/chroma`).
- Knobs:
  - `BATCH_SIZE` (default `128`)
  - `FLUSH_SECONDS` (default `5`)
  - `CHROMA_COLLECTION` (default `logs`)

### query-api
- **GET** `/ask`
  - `q` (required): your question.
  - `since_hours` (default: `48`) — time filter.
  - `k` (default: `8`) — number of passages to use.
  - `env`, `severity` (optional) — metadata filters.
- Returns `{ "markdown": "..." }` with **Answer**, **Highlights**, **Sources**.

Health check:
```bash
curl http://localhost:8000/health
```

---

## Example Queries

- Last 2 days:
```bash
curl "http://localhost:8000/ask?q=noteworthy incidents in the last 2 days&since_hours=48&k=8"
```

- High-severity login failures (24h):
```bash
curl "http://localhost:8000/ask?q=failed logins spike&since_hours=24&severity=high&k=10"
```

- VPN anomalies (72h, prod):
```bash
curl "http://localhost:8000/ask?q=vpn anomalies&since_hours=72&env=prod"
```

---

## Data & Persistence

- **Chroma store**: `./chroma_data/` (created automatically).  
  Delete this folder to reset the vector DB.

---

## Stop / Reset

Stop services:
```bash
docker-compose down
```

Stop and remove data:
```bash
docker-compose down -v
rm -rf ./chroma_data
```

---

## Troubleshooting

- **401/403** from Azure OpenAI: check `AZURE_OPENAI_API_KEY`, RBAC, or network restrictions (Private Link).
- **404**: wrong deployment name or endpoint style; verify your `.env` and that the deployments exist.
- **429**: capacity/quota. Reduce rate/batch or try later.
- **No results** from `/ask`: extend `since_hours`, increase `k`, or confirm producer is running and `log-listener` shows “Upserted … log vectors”.
- **Kafka not healthy**: `docker logs kafka`, ensure ports aren’t used by another process.

---

## Notes / Next Steps

- **Costs**: only embeddings and chat calls hit Azure OpenAI; batch embeddings to control spend.
- **Real SIEM**: point your real pipeline at `kafka:9092` / topic `siem.raw` and disable the demo producer.
- **PII/Security**: redact sensitive fields before embedding; keep structured fields in metadata.
- **Retention**: add a small job to delete vectors older than N days by metadata `ts/day`.
- **Drill-down**: add a `/search` endpoint to fetch raw matching events (no LLM) for investigations.

---

## License

PoC only — adapt for your organization’s policies and security requirements.

## Development
1) Start Kafka (KRaft) first
```bash
docker compose up -d --build kafka
```
2) Kafka healthy (should list topics, maybe empty)
```bash
docker exec -it kafka bash -lc 'kafka-topics --bootstrap-server localhost:9094 --list'
```
3) Bring up Kafka UI (optional, http://localhost:8080)
```bash
docker compose up -d kafka-ui
```
4) Start the log-listener (ingests from Kafka → AOAI embeddings → Chroma)
```bash
docker compose up -d --build log-listener
```
5) Start the query API
```bash
docker compose up -d --build query-api
```

```bash
docker logs -f log-listener
```

```bash
curl -G 'http://localhost:8000/ask' \
  --data-urlencode 'q=noteworthy incidents in the last 2 days' \
  --data-urlencode 'since_hours=48' \
  --data-urlencode 'k=8'
```

```bash
docker compose up -d --build log-producer
```

```bash
docker compose stop log-producer
```



998) All up
```bash
docker compose up -d --build
```

999) Cleanup
```bash
docker compose down -v --remove-orphans --rmi local
rm -rf ./chroma_data
docker system prune -af --volumes
```


```bash
docker exec -it kafka bash -lc 'kafka-console-producer --bootstrap-server localhost:9094 --topic siem.raw'
# paste one line, then Ctrl+C:
# {"@timestamp":"2025-08-20T12:23:00Z","host":"web-01","source":"auth","severity":"high","user":"alice","ip":"203.0.113.5","message":"multiple failed logins","env":"prod"}
```