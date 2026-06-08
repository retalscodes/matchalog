import sqlite3
import json
import asyncio
from datetime import date
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import os
DATA_DIR = Path(os.environ.get("DATA_DIR", Path(__file__).parent))
DB_PATH  = DATA_DIR / "matchalog.db"

# ── DATABASE ──────────────────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn

def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS cups (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            friend     TEXT    NOT NULL,
            name       TEXT    NOT NULL,
            cafe       TEXT,
            area       TEXT,
            rating     INTEGER NOT NULL,
            price      TEXT    NOT NULL,
            color      TEXT    NOT NULL DEFAULT '#4a7c59',
            tags       TEXT    NOT NULL DEFAULT '[]',
            notes      TEXT,
            date       TEXT    NOT NULL,
            reactions  TEXT    NOT NULL DEFAULT '{"🤤":0,"😬":0,"🫶":0}',
            created_at TEXT    NOT NULL DEFAULT (datetime('now'))
        );
        CREATE TABLE IF NOT EXISTS wishlist (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            friend     TEXT    NOT NULL,
            name       TEXT    NOT NULL,
            cafe       TEXT,
            area       TEXT,
            created_at TEXT    NOT NULL DEFAULT (datetime('now'))
        );
    """)
    conn.commit()
    conn.close()

def row_to_cup(row) -> dict:
    d = dict(row)
    d["tags"]      = json.loads(d["tags"])
    d["reactions"] = json.loads(d["reactions"])
    return d

# ── SSE BROADCAST ─────────────────────────────────────────────────────────────

clients: list[asyncio.Queue] = []

async def broadcast(event: str, data: dict):
    msg = f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    for q in clients:
        await q.put(msg)

# ── APP ───────────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield

app = FastAPI(lifespan=lifespan)

# ── MODELS ────────────────────────────────────────────────────────────────────

class CupIn(BaseModel):
    friend: str
    name:   str
    cafe:   Optional[str] = None
    area:   Optional[str] = None
    rating: int
    price:  str
    color:  str = "#4a7c59"
    tags:   list[str] = []
    notes:  Optional[str] = None

class WishIn(BaseModel):
    friend: str
    name:   str
    cafe:   Optional[str] = None
    area:   Optional[str] = None

class ReactIn(BaseModel):
    emoji: str
    delta: int  # 1 or -1

# ── ROUTES ────────────────────────────────────────────────────────────────────

@app.get("/api/cups")
def list_cups():
    conn = get_db()
    rows = conn.execute("SELECT * FROM cups ORDER BY created_at DESC").fetchall()
    conn.close()
    return [row_to_cup(r) for r in rows]

@app.post("/api/cups")
async def add_cup(cup: CupIn):
    conn = get_db()
    cur = conn.execute(
        "INSERT INTO cups (friend, name, cafe, area, rating, price, color, tags, notes, date) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (cup.friend, cup.name, cup.cafe or None, cup.area or None,
         cup.rating, cup.price, cup.color, json.dumps(cup.tags), cup.notes or None,
         date.today().isoformat())
    )
    conn.commit()
    row = conn.execute("SELECT * FROM cups WHERE id=?", (cur.lastrowid,)).fetchone()
    conn.close()
    result = row_to_cup(row)
    await broadcast("cup_added", result)
    return result

@app.post("/api/cups/{cup_id}/react")
async def react(cup_id: int, body: ReactIn):
    if body.emoji not in ("🤤", "😬", "🫶"):
        raise HTTPException(400, "Invalid emoji")
    conn = get_db()
    row = conn.execute("SELECT reactions FROM cups WHERE id=?", (cup_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(404)
    reacts = json.loads(row["reactions"])
    reacts[body.emoji] = max(0, reacts.get(body.emoji, 0) + body.delta)
    conn.execute("UPDATE cups SET reactions=? WHERE id=?", (json.dumps(reacts, ensure_ascii=False), cup_id))
    conn.commit()
    conn.close()
    payload = {"cup_id": cup_id, "reactions": reacts}
    await broadcast("reaction", payload)
    return reacts

@app.get("/api/wishlist")
def list_wishlist():
    conn = get_db()
    rows = conn.execute("SELECT * FROM wishlist ORDER BY created_at DESC").fetchall()
    conn.close()
    return [dict(r) for r in rows]

@app.post("/api/wishlist")
async def add_wish(wish: WishIn):
    conn = get_db()
    cur = conn.execute(
        "INSERT INTO wishlist (friend, name, cafe, area) VALUES (?,?,?,?)",
        (wish.friend, wish.name, wish.cafe or None, wish.area or None)
    )
    conn.commit()
    row = conn.execute("SELECT * FROM wishlist WHERE id=?", (cur.lastrowid,)).fetchone()
    conn.close()
    result = dict(row)
    await broadcast("wish_added", result)
    return result

@app.delete("/api/wishlist/{wish_id}")
async def claim_wish(wish_id: int):
    conn = get_db()
    if not conn.execute("SELECT id FROM wishlist WHERE id=?", (wish_id,)).fetchone():
        conn.close()
        raise HTTPException(404)
    conn.execute("DELETE FROM wishlist WHERE id=?", (wish_id,))
    conn.commit()
    conn.close()
    await broadcast("wish_claimed", {"id": wish_id})
    return {"ok": True}

# ── SSE ───────────────────────────────────────────────────────────────────────

@app.get("/stream")
async def stream():
    q: asyncio.Queue = asyncio.Queue()
    clients.append(q)

    async def gen():
        try:
            yield "data: connected\n\n"
            while True:
                msg = await q.get()
                yield msg
        except asyncio.CancelledError:
            pass
        finally:
            if q in clients:
                clients.remove(q)

    return StreamingResponse(gen(), media_type="text/event-stream", headers={
        "Cache-Control":    "no-cache",
        "X-Accel-Buffering": "no",
        "Connection":       "keep-alive",
    })

# ── STATIC ────────────────────────────────────────────────────────────────────

app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
