# app/query_api/main.py
import os
import time
import logging
from typing import Dict, Any, Optional, List, Tuple

from fastapi import FastAPI, Query, Body, HTTPException
from pydantic import BaseModel

import chromadb
import chromadb.errors as cerrors
from openai import AzureOpenAI

# ---------- logging ----------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("query-api")

# ---------- env ----------
CHROMA_PATH = os.getenv("CHROMA_PATH", "/data/chroma")
COLLECTION  = os.getenv("CHROMA_COLLECTION", "logs")

API_VERSION   = os.getenv("AZURE_OPENAI_API_VERSION", "2024-10-21")
AOAI_ENDPOINT = os.getenv("AZURE_OPENAI_ENDPOINT")
AOAI_KEY      = os.getenv("AZURE_OPENAI_API_KEY")
EMBED_MODEL   = os.getenv("AZURE_OPENAI_EMBEDDINGS_DEPLOYMENT", "text-embedding-3-large")
CHAT_MODEL    = os.getenv("AZURE_OPENAI_CHAT_DEPLOYMENT", "gpt-4o-mini-chat")

# What we consider “security noteworthy” by default
DEFAULT_NOTEWORTHY_SOURCES = ["auth", "vpn", "ids", "firewall", "edr", "iam", "kubernetes"]

if not AOAI_ENDPOINT or not AOAI_KEY:
    log.error("Missing Azure OpenAI envs: AZURE_OPENAI_ENDPOINT or AZURE_OPENAI_API_KEY")

# ---------- clients ----------
try:
    aoai = AzureOpenAI(api_key=AOAI_KEY, azure_endpoint=AOAI_ENDPOINT, api_version=API_VERSION)
    log.info("Azure OpenAI client initialized.")
except Exception as e:
    log.exception("Azure OpenAI client init failed: %s", e)
    aoai = None

chroma = chromadb.PersistentClient(path=CHROMA_PATH)
coll = chroma.get_or_create_collection(name=COLLECTION)

app = FastAPI(title="SIEM RAG PoC")

# ---------- models ----------
class AskRequest(BaseModel):
    q: str
    since_hours: int = 48
    k: int = 8
    env: Optional[str] = None
    severity: Optional[str] = None
    noteworthy: bool = False

# ---------- helpers ----------
def build_where(
    since_hours: int,
    env: Optional[str],
    severity: Optional[str],
    noteworthy: bool,
) -> Dict[str, Any]:
    """Build a Chroma 'where' that always has a single top-level operator ($and)."""
    ts_min = int(time.time()) - max(1, since_hours) * 3600
    filters: List[Dict[str, Any]] = [{"ts": {"$gte": ts_min}}]
    if env:
        filters.append({"env": env})

    if noteworthy:
        # If caller gave explicit severity, honor it; else force high/critical
        if severity:
            filters.append({"severity": severity})
        else:
            filters.append({"severity": {"$in": ["high", "critical", "HIGH", "CRITICAL"]}})
        filters.append({"source": {"$in": DEFAULT_NOTEWORTHY_SOURCES}})
    elif severity:
        filters.append({"severity": severity})

    where = {"$and": filters}  # single operator at top-level
    log.info("WHERE filter: %s", where)
    return where

def embed(text: str) -> Optional[List[float]]:
    if aoai is None:
        log.warning("Embeddings skipped: Azure client not initialized.")
        return None
    try:
        return aoai.embeddings.create(model=EMBED_MODEL, input=[text]).data[0].embedding
    except Exception as e:
        log.exception("Embeddings call failed: %s", e)
        return None

def ann_query(q_emb: List[float], where: Dict[str, Any], k: int) -> Tuple[List[str], List[Dict[str, Any]]]:
    res = coll.query(
        query_embeddings=[q_emb],
        n_results=max(k, 16),
        include=["documents", "metadatas"],
        where=where,
    )
    docs = (res.get("documents") or [[]])[0][:k]
    metas = (res.get("metadatas") or [[]])[0][:k]
    return docs, metas

def scan_query(where: Dict[str, Any], k: int) -> Tuple[List[str], List[Dict[str, Any]]]:
    # NOTE: no include=["ids"] here; some Chroma builds reject it
    got = coll.get(where=where, limit=2000)  # ids, documents, metadatas by default
    docs: List[str] = got.get("documents") or []
    metas: List[Dict[str, Any]] = got.get("metadatas") or []
    if metas and isinstance(metas[0], dict) and "ts" in metas[0]:
        order = sorted(range(len(metas)), key=lambda i: metas[i].get("ts", 0), reverse=True)
        docs = [docs[i] for i in order][:k]
        metas = [metas[i] for i in order][:k]
    else:
        docs = docs[:k]
        metas = metas[:k]
    log.info("scan_query returned %d docs", len(docs))
    return docs, metas

def query_chroma(
    q: str,
    since_hours: int,
    k: int,
    env: Optional[str],
    severity: Optional[str],
    noteworthy: bool,
) -> Tuple[List[str], List[Dict[str, Any]]]:
    where = build_where(since_hours, env, severity, noteworthy)

    # Try ANN first (needs embeddings) with small retry (helps HNSW races)
    q_emb = embed(q)
    if q_emb:
        for attempt in range(3):
            try:
                docs, metas = ann_query(q_emb, where, k)
                if docs:
                    return docs, metas
            except (cerrors.InternalError, cerrors.InvalidDimensionException, RuntimeError) as e:
                log.warning("ANN query failed (attempt %d/3): %s", attempt + 1, e, exc_info=True)
                time.sleep(0.2 * (attempt + 1))
            except Exception as e:
                log.exception("Unexpected ANN error: %s", e)
                break

    # Fallback: metadata-filtered scan
    try:
        return scan_query(where, k)
    except Exception as e:
        log.exception("Fallback scan failed: %s", e)
        return [], []

def build_context_and_sources(docs: List[str], metas: List[Dict[str, Any]]) -> Tuple[str, Dict[str, str]]:
    tag_map: Dict[str, str] = {}
    labeled: List[str] = []
    for i, (doc, m) in enumerate(zip(docs, metas), start=1):
        tag = f"[S{i}]"
        desc = f"{m.get('day')} {m.get('host')} {m.get('source')} (sev={m.get('severity')}) event_id={m.get('event_id')}"
        tag_map[tag] = desc
        labeled.append(f"{tag} {doc}")
    return "\n\n".join(labeled), tag_map

def fallback_markdown(q: str, docs: List[str], tag_map: Dict[str, str]) -> str:
    if not docs:
        return "## Answer\n- No matching logs in the selected window.\n\n## Highlights\n- *(none)*\n\n## Sources\n- *(none)*"
    heads = "\n".join(f"- {t} {d}" for t, d in tag_map.items())
    return f"## Answer\n- Top matches for: _{q}_ (chat unavailable)\n\n## Highlights\n- *(none)*\n\n## Sources\n{heads}"

# ---------- endpoints ----------
@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/stats")
def stats():
    try:
        n = coll.count()  # type: ignore[attr-defined]
        return {"count": n}
    except Exception:
        got = coll.get(limit=1)
        return {"count_estimate": len(got.get("ids", []))}

@app.get("/ask")
def ask_get(
    q: str = Query(..., description="Your question"),
    since_hours: int = Query(48, ge=1, le=24*14),
    k: int = Query(8, ge=1, le=50),
    env: Optional[str] = Query(None),
    severity: Optional[str] = Query(None),
    noteworthy: bool = Query(False, description="If true, force high/critical + core security sources"),
):
    docs, metas = query_chroma(q, since_hours, k, env, severity, noteworthy)
    if not docs:
        return {"markdown": "## Answer\n- No matching logs in the selected window.\n\n## Highlights\n- *(none)*\n\n## Sources\n- *(none)*"}

    context, tag_map = build_context_and_sources(docs, metas)

    if aoai is None or not CHAT_MODEL:
        md = fallback_markdown(q, docs, tag_map)
        sources_lines = ["\n## Sources"] + [f"- {tag} {desc}" for tag, desc in tag_map.items()]
        return {"markdown": md + "\n" + "\n".join(sources_lines)}

    system = "Answer only from the provided log snippets. If uncertain, say you don't know."
    prompt = (
        f"Question: {q}\n\n"
        f"Context (each line has a source tag like [S1]):\n{context}\n\n"
        f"Write MARKDOWN with sections:\n"
        f"## Answer\n- Bullet points with notable incidents.\n\n"
        f"## Highlights\n- 3–6 short DIRECT quotes (≤160 chars) ending with their [S#].\n\n"
        f"Use only the context above."
    )

    try:
        chat = aoai.chat.completions.create(
            model=CHAT_MODEL,
            messages=[{"role": "system", "content": system}, {"role": "user", "content": prompt}],
            temperature=0.1,
            max_tokens=700,
        )
        answer = (chat.choices[0].message.content or "").strip()
    except Exception as e:
        log.exception("Chat call failed: %s", e)
        answer = fallback_markdown(q, docs, tag_map)

    sources_lines = ["\n## Sources"] + [f"- {tag} {desc}" for tag, desc in tag_map.items()]
    return {"markdown": answer + "\n" + "\n".join(sources_lines)}

@app.post("/ask")
def ask_post(body: AskRequest = Body(...)):
    return ask_get(
        q=body.q,
        since_hours=body.since_hours,
        k=body.k,
        env=body.env,
        severity=body.severity,
        noteworthy=body.noteworthy,
    )