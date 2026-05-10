import os
import time
import hashlib
import asyncio
import json
from contextlib import asynccontextmanager
from typing import Optional

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from consistent_hash import ConsistentHashRing, Node

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STORAGE_NODES = os.getenv("STORAGE_NODES", "storage-shard-0:8010,storage-shard-1:8010")
STREAM_NAME = os.getenv("ANALYTICS_STREAM", "analytics:events")
BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")

BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

def to_base62(n: int) -> str:
    if n == 0:
        return BASE62[0]
    out = []
    while n:
        out.append(BASE62[n % 62])
        n //= 62
    return "".join(reversed(out))

def make_code(url: str) -> str:
    digest = hashlib.sha256(f"{url}{time.time_ns()}".encode()).hexdigest()
    return to_base62(int(digest[:16], 16))[:7].ljust(7, "0")

redis_client: aioredis.Redis = None
ring: ConsistentHashRing = None
http: httpx.AsyncClient = None


def parse_nodes(raw: str) -> list[Node]:
    nodes = []
    for i, entry in enumerate(raw.split(",")):
        host, port = entry.strip().rsplit(":", 1)
        nodes.append(Node(node_id=f"shard-{i}", host=host.strip(), port=int(port)))
    return nodes


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, ring, http
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    ring = ConsistentHashRing(vnodes_per_node=100)
    for node in parse_nodes(STORAGE_NODES):
        ring.add_node(node)
    http = httpx.AsyncClient(timeout=6.0)
    try:
        await redis_client.xgroup_create(STREAM_NAME, "analytics-workers", id="0", mkstream=True)
    except Exception:
        pass
    yield
    await http.aclose()
    await redis_client.aclose()


app = FastAPI(lifespan=lifespan)


class ShortenRequest(BaseModel):
    url: str
    ttl_seconds: Optional[int] = None

    def validate(self):
        if not self.url.startswith(("http://", "https://")):
            raise ValueError("Invalid URL")


async def write_to_shard(node: Node, code: str, payload: dict) -> bool:
    try:
        r = await http.put(f"{node.url}/urls/{code}", json=payload)
        return r.status_code == 200
    except Exception:
        return False


@app.get("/health")
async def health():
    return {"status": "ok", "ring": ring.stats()}


@app.post("/shorten", status_code=201)
async def shorten(req: ShortenRequest):
    try:
        req.validate()
    except ValueError as e:
        raise HTTPException(422, str(e))

    code = make_code(req.url)
    now = int(time.time())
    payload = {
        "short_code": code,
        "original_url": req.url,
        "created_at": now,
        "expires_at": now + req.ttl_seconds if req.ttl_seconds else None,
    }

    primary, secondary = ring.get_nodes(code)
    if not primary:
        raise HTTPException(503, "No storage nodes available")

    ok = await write_to_shard(primary, code, payload)
    if not ok:
        ring.mark_unhealthy(primary.node_id)
        if secondary:
            ok = await write_to_shard(secondary, code, payload)
        if not ok:
            raise HTTPException(503, "Write failed")

    if secondary:
        asyncio.create_task(write_to_shard(secondary, code, payload))

    await redis_client.setex(f"url:{code}", req.ttl_seconds or 3600, json.dumps(payload))

    asyncio.create_task(redis_client.xadd(
        STREAM_NAME,
        {"type": "url.created", "code": code, "ts": str(now)},
        maxlen=50000, approximate=True
    ))

    return {
        "short_url": f"{BASE_URL}/r/{code}",
        "short_code": code,
        "original_url": req.url,
        "shard": primary.node_id,
    }


@app.get("/urls/{code}")
async def resolve(code: str):
    cached = await redis_client.get(f"url:{code}")
    if cached:
        return json.loads(cached)

    primary, secondary = ring.get_nodes(code)
    for node in [primary, secondary]:
        if node is None:
            continue
        try:
            r = await http.get(f"{node.url}/urls/{code}")
            if r.status_code == 200:
                data = r.json()
                await redis_client.setex(f"url:{code}", 3600, json.dumps(data))
                return data
        except Exception:
            continue

    raise HTTPException(404, "Not found")
