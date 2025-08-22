# app/log_listener/main.py
import os
import json
import time
import hashlib
import traceback
from datetime import datetime
from dateutil import parser as dtp

from kafka import KafkaConsumer
import chromadb
from openai import AzureOpenAI

# ---------- tiny logger ----------
def log(*args):
    print(datetime.utcnow().isoformat(), "-", *args, flush=True)

def require_env(name: str) -> str:
    v = os.getenv(name)
    if not v:
        raise RuntimeError(f"Missing env: {name}")
    return v

# ---------- helpers ----------
def to_epoch(ts: str) -> int:
    try:
        return int(dtp.parse(ts).timestamp())
    except Exception:
        return int(time.time())

def semantic_text(evt: dict) -> str:
    ts = evt.get("@timestamp")
    return (
        f"[{(evt.get('severity') or 'unknown').upper()}] "
        f"{evt.get('source','?')} on {evt.get('host','?')} at {ts}: "
        f"{evt.get('message','(no message)')} "
        f"(user={evt.get('user','-')}, ip={evt.get('ip','-')})"
    )

# ---------- config ----------
CHROMA_PATH = require_env("CHROMA_PATH")            # e.g., /data/chroma
COLLECTION  = require_env("CHROMA_COLLECTION")      # e.g., logs

BOOTSTRAP = require_env("KAFKA_BOOTSTRAP")          # kafka:9092
TOPIC     = require_env("KAFKA_TOPIC")              # siem.raw
GROUP     = os.getenv("KAFKA_GROUP", "log-listener")

API_VERSION   = os.getenv("AZURE_OPENAI_API_VERSION", "2024-10-21")
AOAI_ENDPOINT = require_env("AZURE_OPENAI_ENDPOINT")
AOAI_KEY      = require_env("AZURE_OPENAI_API_KEY")
EMBED_MODEL   = require_env("AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT")

BATCH_SIZE    = int(os.getenv("BATCH_SIZE", "128"))
FLUSH_SECONDS = int(os.getenv("FLUSH_SECONDS", "5"))

# ---------- clients with simple retry ----------
aoai = None
for attempt in range(1, 11):
    try:
        aoai = AzureOpenAI(api_key=AOAI_KEY, azure_endpoint=AOAI_ENDPOINT, api_version=API_VERSION)
        # quick health probe
        _dim = len(aoai.embeddings.create(model=EMBED_MODEL, input=["ok"]).data[0].embedding)
        log(f"Azure OpenAI embeddings OK (dim={_dim})")
        break
    except Exception as e:
        log(f"AOAI init failed (try {attempt}/10): {e}")
        time.sleep(2)
if aoai is None:
    log("AOAI init failed after retries; sleeping to keep logs visible.")
    while True:
        time.sleep(60)

consumer = None
for attempt in range(1, 21):
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP,
            group_id=GROUP,
            enable_auto_commit=True,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=1000,  # non-blocking loop
        )
        log("Kafka consumer connected.")
        break
    except Exception as e:
        log(f"Kafka connect failed (try {attempt}/20): {e}")
        time.sleep(2)
if consumer is None:
    log("Kafka connect failed after retries; sleeping to keep logs visible.")
    while True:
        time.sleep(60)

chroma = chromadb.PersistentClient(path=CHROMA_PATH)
coll = chroma.get_or_create_collection(name=COLLECTION)

# ---------- buffers ----------
buf_docs, buf_metas, buf_ids = [], [], []
last_flush = time.time()

def flush():
    global buf_docs, buf_metas, buf_ids, last_flush
    if not buf_docs:
        return

    # dedupe within batch by id (defensive)
    unique = {}
    for _id, doc, meta in zip(buf_ids, buf_docs, buf_metas):
        if _id not in unique:
            unique[_id] = (doc, meta)
    if len(unique) < len(buf_ids):
        log(f"Deduped {len(buf_ids) - len(unique)} duplicate IDs in batch")

    ids   = list(unique.keys())
    docs  = [v[0] for v in unique.values()]
    metas = [v[1] for v in unique.values()]

    try:
        emb = aoai.embeddings.create(model=EMBED_MODEL, input=docs)
        vecs = [d.embedding for d in emb.data]
        coll.upsert(ids=ids, embeddings=vecs, documents=docs, metadatas=metas)
        # tiny yield to reduce read/write race windows
        time.sleep(0.1)
        log(f"Upserted {len(ids)} log vectors.")
    except Exception as e:
        log("Embedding/upsert error:", e)
        log(traceback.format_exc())

    buf_docs, buf_metas, buf_ids = [], [], []
    last_flush = time.time()

log("Log listener started; batching records for embedding...")
while True:
    try:
        msg = next(consumer, None)
        if msg is None:
            # periodic flush
            if (time.time() - last_flush) >= FLUSH_SECONDS:
                flush()
            continue

        evt = msg.value if isinstance(msg.value, dict) else {}
        ts = evt.get("@timestamp")
        ts_epoch = to_epoch(ts) if ts else int(time.time())

        text = semantic_text(evt)

        # GUARANTEED-UNIQUE ID per record
        eid = f"{msg.topic}:{msg.partition}:{msg.offset}"

        # Optional stable fingerprint (for grouping) - keep in metadata
        fingerprint = hashlib.sha1(json.dumps(evt, sort_keys=True).encode("utf-8")).hexdigest()

        meta = {
            "ts": ts_epoch,
            "day": datetime.utcfromtimestamp(ts_epoch).strftime("%Y-%m-%d"),
            "source": evt.get("source"),
            "severity": evt.get("severity"),
            "host": evt.get("host"),
            "env": evt.get("env", "prod"),
            "event_id": eid,
            "fingerprint": fingerprint,
        }

        buf_docs.append(text)
        buf_metas.append(meta)
        buf_ids.append(eid)

        if len(buf_docs) >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_SECONDS:
            flush()

    except Exception as e:
        log("Main loop error:", e)
        log(traceback.format_exc())
        time.sleep(1)