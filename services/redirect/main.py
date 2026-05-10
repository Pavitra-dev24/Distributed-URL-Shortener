import os
import time
import json
from contextlib import asynccontextmanager

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
SHORTENER_URL = os.getenv("SHORTENER_URL", "http://shortener:8001")
STREAM_NAME = os.getenv("ANALYTICS_STREAM", "analytics:events")

redis_client: aioredis.Redis = None
http: httpx.AsyncClient = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, http
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    http = httpx.AsyncClient(timeout=5.0)
    yield
    await http.aclose()
    await redis_client.aclose()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/resolve/{code}")
async def resolve(code: str, request: Request):
    cached = await redis_client.get(f"url:{code}")
    if cached:
        data = json.loads(cached)
    else:
        try:
            r = await http.get(f"{SHORTENER_URL}/urls/{code}")
            r.raise_for_status()
            data = r.json()
            await redis_client.setex(f"url:{code}", 3600, json.dumps(data))
        except httpx.HTTPStatusError as e:
            raise HTTPException(e.response.status_code)
        except Exception:
            raise HTTPException(502)

    expires_at = data.get("expires_at")
    if expires_at and time.time() > expires_at:
        await redis_client.delete(f"url:{code}")
        raise HTTPException(410, "Expired")

    await redis_client.xadd(
        STREAM_NAME,
        {
            "type": "url.click",
            "code": code,
            "ip": request.headers.get("X-Forwarded-For", request.client.host if request.client else ""),
            "ts": str(int(time.time() * 1000)),
        },
        maxlen=50000, approximate=True
    )

    return {"original_url": data["original_url"]}
