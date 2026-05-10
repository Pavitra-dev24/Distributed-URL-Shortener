import os
import asyncio
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import RedirectResponse

SHORTENER_URL = os.getenv("SHORTENER_URL", "http://shortener:8001")
REDIRECT_URL = os.getenv("REDIRECT_URL", "http://redirect:8002")

http: httpx.AsyncClient = None


async def fetch_with_retry(fn, retries=3, delay=0.2):
    for i in range(retries):
        try:
            return await fn()
        except Exception as e:
            if i == retries - 1:
                raise
            await asyncio.sleep(delay * (2 ** i))


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http
    http = httpx.AsyncClient(timeout=8.0)
    yield
    await http.aclose()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    results = {}
    for name, url in [("shortener", SHORTENER_URL), ("redirect", REDIRECT_URL)]:
        try:
            r = await http.get(f"{url}/health", timeout=2.0)
            results[name] = "ok" if r.status_code == 200 else "degraded"
        except Exception:
            results[name] = "unreachable"
    return {"status": "ok", "services": results}


@app.post("/shorten", status_code=201)
async def shorten(request: Request):
    body = await request.json()
    try:
        resp = await fetch_with_retry(
            lambda: http.post(f"{SHORTENER_URL}/shorten", json=body)
        )
        resp.raise_for_status()
        return resp.json()
    except httpx.HTTPStatusError as e:
        raise HTTPException(e.response.status_code, detail=e.response.text)
    except Exception as e:
        raise HTTPException(502, detail=str(e))


@app.get("/r/{code}")
async def redirect(code: str):
    try:
        resp = await fetch_with_retry(
            lambda: http.get(f"{REDIRECT_URL}/resolve/{code}")
        )
        resp.raise_for_status()
        return RedirectResponse(url=resp.json()["original_url"], status_code=302)
    except httpx.HTTPStatusError as e:
        raise HTTPException(e.response.status_code)
    except Exception as e:
        raise HTTPException(502, detail=str(e))
