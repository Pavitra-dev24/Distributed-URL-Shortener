import os
import asyncio
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

SHARD_ID = os.getenv("SHARD_ID", "shard-0")
DB_PATH = os.getenv("DB_PATH", f"/data/{SHARD_ID}.db")

db: sqlite3.Connection = None


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS urls (
            short_code   TEXT PRIMARY KEY,
            original_url TEXT NOT NULL,
            created_at   INTEGER NOT NULL,
            expires_at   INTEGER
        )
    """)
    conn.commit()
    return conn


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db
    db = await asyncio.get_event_loop().run_in_executor(None, init_db)
    yield
    db.close()


app = FastAPI(lifespan=lifespan)


class URLRecord(BaseModel):
    short_code: str
    original_url: str
    created_at: int
    expires_at: Optional[int] = None


@app.get("/health")
async def health():
    return {"status": "ok", "shard": SHARD_ID}


@app.put("/urls/{code}")
async def put_url(code: str, record: URLRecord):
    def write():
        db.execute("""
            INSERT INTO urls (short_code, original_url, created_at, expires_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(short_code) DO UPDATE SET
                original_url = excluded.original_url,
                expires_at   = excluded.expires_at
        """, (code, record.original_url, record.created_at, record.expires_at))
        db.commit()
    await asyncio.get_event_loop().run_in_executor(None, write)
    return {"ok": True}


@app.get("/urls/{code}")
async def get_url(code: str):
    def read():
        row = db.execute("SELECT * FROM urls WHERE short_code = ?", (code,)).fetchone()
        return dict(row) if row else None
    data = await asyncio.get_event_loop().run_in_executor(None, read)
    if data is None:
        raise HTTPException(404)
    return data
