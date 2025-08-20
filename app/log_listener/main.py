import os, json, time, hashlib, traceback, socket, sys
from datetime import datetime
from dateutil import parser as dtp
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient
import chromadb
from openai import AzureOpenAI

# -------- Helpers --------
def mask(s: str, front=4, back=3):
    if not s: return ""
    if len(s) <= front + back: return "*" * len(s)
    return s[:front] + "*" * (len(s) - front - back) + s[-back:]

def log(*args):  # timestamped print
    print(datetime.utcnow().isoformat(), "-", *args, flush=True)

def require_env(name):
    v = os.getenv(name)
    if not v:
        raise RuntimeError(f"Missing env: {name}")
    return v

def dump_env():
    log("Environment (masked):")
    for k in [
        "KAFKA_BOOTSTRAP","KAFKA_TOPIC","KAFKA_GROUP",
        "CHROMA_PATH","CHROMA_COLLECTION",
        "AZURE_OPENAI_ENDPOINT","AZURE_OPENAI_API_VERSION",
        "AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT",
        "AZURE_OPENAI_CHAT_DEPLOYMENT"
    ]:
        v = os.getenv(k)
        if k == "AZURE_OPENAI_API_KEY":
            continue
        log(f"  {k}=", v)
    key = os.getenv("AZURE_OPENAI_API_KEY")
    if key:
        log("  AZURE_OPENAI_API_KEY=", mask(key))

def resolve_dns(host):
    try:
        return socket.gethostbyname_ex(host)
    except Exception as e:
        return f"DNS error: {e}"

def to_epoch(ts: str) -> int:
    try:
        return int(dtp.parse(ts).timestamp())
    except Exception:
        return int(time.time())

def semantic_text(evt: dict) -> str:
    ts = evt.get("@timestamp")
    return (
        f"[{evt.get('severity','unknown').upper()}] "
        f"{evt.get('source','?')} on {evt.get('host','?')} at {ts}: "
        f"{evt.get('message','(no message)')} "
        f"(user={evt.get('user','-')}, ip={evt.get('ip','-')})"
    )

def event_id(evt: dict) -> str:
    h = hashlib.sha1(json.dumps(evt, sort_keys=True).encode("utf-8")).hexdigest()
    return h

# -------- Preflight checks --------
def check_aoai():
    endpoint = require_env("AZURE_OPENAI_ENDPOINT")
    api_key = require_env("AZURE_OPENAI_API_KEY")
    api_ver = os.getenv("AZURE_OPENAI_API_VERSION","2024-10-21")
    emb_model = require_env("AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT")

    host = endpoint.split("://",1)[-1].split("/",1)[0]
    log("AOAI endpoint:", endpoint, "| DNS:", resolve_dns(host))
    client = AzureOpenAI(api_key=api_key, azure_endpoint=endpoint, api_version=api_ver)

    try:
        resp = client.embeddings.create(model=emb_model, input=["healthcheck"])
        dim = len(resp.data[0].embedding)
        log(f"AOAI embeddings OK (dim={dim})")
        return client
    except Exception as e:
        log("AOAI embeddings FAILED:", e)
        log(traceback.format_exc())
        raise

def check_kafka():
    bootstrap = require_env("KAFKA_BOOTSTRAP")
    topic = require_env("KAFKA_TOPIC")
    log("Kafka bootstrap:", bootstrap)
    try:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=5000)
        topics = sorted(admin.list_topics())
        log(f"Kafka admin OK, topics={topics[:10]}{'...' if len(topics)>10 else ''}")
    except Exception as e:
        log("Kafka admin FAILED:", e)
        log(traceback.format_exc())
        raise

    # Consumer quick connect
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap,
            group_id=os.getenv("KAFKA_GROUP","log-listener"),
            enable_auto_commit=True,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=2000,  # let it timeout so we can continue
        )
        log("Kafka consumer OK (connected).")
        consumer.close()
    except Exception as e:
        log("Kafka consumer FAILED:", e)
        log(traceback.format_exc())
        raise

def preflight():
    dump_env()
    check_kafka()
    client = check_aoai()
    return client

# -------- Main run loop --------
def run():
    log("Log listener starting…")
    client = None

    # Retry AOAI init
    for attempt in range(1, 11):
        try:
            client = check_aoai()
            break
        except Exception:
            log(f"AOAI init retry {attempt}/10 in 3s…")
            time.sleep(3)
    if client is None:
        log("AOAI init failed after retries. Sleeping to avoid crash loop.")
        while True: time.sleep(60)

    # Retry Kafka connect
    bootstrap = require_env("KAFKA_BOOTSTRAP")
    topic = require_env("KAFKA_TOPIC")
    group = os.getenv("KAFKA_GROUP","log-listener")
    for attempt in range(1, 21):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap,
                group_id=group,
                enable_auto_commit=True,
                auto_offset_reset="earliest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            log("Kafka consumer connected.")
            break
        except Exception as e:
            log(f"Kafka connect failed (try {attempt}/20):", e)
            time.sleep(3)
    else:
        log("Kafka connect failed after retries. Sleeping to avoid crash loop.")
        while True: time.sleep(60)

    chroma_path = require_env("CHROMA_PATH")
    collection = require_env("CHROMA_COLLECTION")
    chroma = chromadb.PersistentClient(path=chroma_path)
    coll = chroma.get_or_create_collection(name=collection)

    batch_size = int(os.getenv("BATCH_SIZE","128"))
    flush_seconds = int(os.getenv("FLUSH_SECONDS","5"))

    buf_docs, buf_metas, buf_ids = [], [], []
    last_flush = time.time()

    def flush():
        nonlocal buf_docs, buf_metas, buf_ids, last_flush
        if not buf_docs: return
        try:
            emb = client.embeddings.create(model=require_env("AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT"), input=buf_docs)
            vecs = [d.embedding for d in emb.data]
            coll.upsert(ids=buf_ids, embeddings=vecs, documents=buf_docs, metadatas=buf_metas)
            log(f"Upserted {len(buf_docs)} log vectors.")
        except Exception as e:
            log("Embedding/upsert error:", e)
            log(traceback.format_exc())
        buf_docs, buf_metas, buf_ids = [], [], []
        last_flush = time.time()

    log("Log listener started; batching records for embedding...")
    while True:
        try:
            # poll for up to 1s
            msg = next(consumer, None)
            if msg is None:
                # periodic flush
                if (time.time() - last_flush) >= flush_seconds:
                    flush()
                continue

            evt = msg.value if isinstance(msg.value, dict) else {}
            ts = evt.get("@timestamp")
            ts_epoch = to_epoch(ts) if ts else int(time.time())
            text = semantic_text(evt)
            eid  = event_id(evt)
            meta = {
                "ts": ts_epoch,
                "day": datetime.utcfromtimestamp(ts_epoch).strftime("%Y-%m-%d"),
                "source": evt.get("source"),
                "severity": evt.get("severity"),
                "host": evt.get("host"),
                "env": evt.get("env","prod"),
                "event_id": eid,
            }
            buf_docs.append(text); buf_metas.append(meta); buf_ids.append(eid)

            if len(buf_docs) >= batch_size or (time.time() - last_flush) >= flush_seconds:
                flush()

        except Exception as e:
            log("Main loop error:", e)
            log(traceback.format_exc())
            time.sleep(2)  # backoff but keep container alive

if __name__ == "__main__":
    # Optional diagnostics mode: run preflight and keep container alive
    if os.getenv("DIAGNOSTICS") == "1":
        try:
            preflight()
            log("Diagnostics OK. Sleeping (DIAGNOSTICS=1) …")
        except Exception:
            log("Diagnostics FAILED. See errors above. Sleeping to keep logs visible …")
        while True: time.sleep(3600)

    # Normal mode
    try:
        run()
    except Exception as e:
        log("Fatal error:", e)
        log(traceback.format_exc())
        # Don't exit; avoid crash loop so logs stay visible
        while True: time.sleep(3600)