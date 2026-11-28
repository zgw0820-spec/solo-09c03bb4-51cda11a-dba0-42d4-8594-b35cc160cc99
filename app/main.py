"""FastAPI drill page: byte-range locks on a shared NFS-style job index.

Scenario (printing-shop imposition stations):
  * stations acquire / release / reclaim byte-range locks on one sample file;
  * a trial write is allowed only when a *valid* lock held by that station
    fully covers the requested byte range;
  * after a service restart, previously held locks enter a grace period and
    can only be reclaimed by their original station; fresh applications are
    refused while the period is active;
  * a second restart inside the grace period preserves reclaimable locks and
    does not bring released ones back;
  * when every old lock is reclaimed or released, the period ends early;
  * when the deadline passes, un-reclaimed ranges are reallocatable and late
    reclaims are refused.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import database as db

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GRACE_PERIOD_SECONDS = float(os.environ.get("GRACE_PERIOD_SECONDS", "60"))
DATA_DIR = os.environ.get("DATA_DIR", "/data")
SAMPLE_FILE = os.environ.get("SAMPLE_FILE", os.path.join(DATA_DIR, "sample.bin"))
SAMPLE_FILE_SIZE = int(os.environ.get("SAMPLE_FILE_SIZE", "1048576"))  # 1 MiB
MAX_LOCK_LENGTH = int(os.environ.get("MAX_LOCK_LENGTH", str(SAMPLE_FILE_SIZE)))

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class LockRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)


class ReclaimRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)


class WriteRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)
    pattern: str | None = Field(default=None, max_length=32)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _row_to_lock(row) -> dict:
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "start": row["start"],
        "length": row["length"],
        "end": row["start"] + row["length"],
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _validate_range(start: int, length: int) -> None:
    if start + length > SAMPLE_FILE_SIZE:
        raise HTTPException(
            status_code=422,
            detail=(
                f"range [{start}, {start + length}) exceeds sample file "
                f"size {SAMPLE_FILE_SIZE}"
            ),
        )
    if length > MAX_LOCK_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"lock length {length} exceeds maximum {MAX_LOCK_LENGTH}",
        )


def _overlapping_active_lock(conn, start: int, length: int, exclude_id: int | None = None):
    """Return an active (held/reclaimable) lock overlapping [start, start+length)."""
    end = start + length
    sql = (
        "SELECT * FROM locks WHERE status IN ('held', 'reclaimable') "
        "AND start < ? AND (start + length) > ? "
        "ORDER BY id"
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql = sql.replace("ORDER BY id", "AND id != ? ORDER BY id")
        params.append(exclude_id)
    return conn.execute(sql, params).fetchone()


def _state_payload(conn) -> dict:
    now = time.time()
    db.sweep_expired(conn, now)
    deadline = db.grace_deadline(conn)
    active = db.grace_active(conn, now)
    locks = [
        _row_to_lock(r)
        for r in conn.execute("SELECT * FROM locks ORDER BY id").fetchall()
    ]
    attempts = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM write_attempts ORDER BY id DESC LIMIT 20"
        ).fetchall()
    ]
    return {
        "now": now,
        "grace": {
            "active": active,
            "deadline": deadline,
            "remaining_seconds": max(0.0, deadline - now) if deadline and active else 0,
            "grace_period_seconds": GRACE_PERIOD_SECONDS,
            "reclaimable": db.reclaimable_count(conn),
        },
        "sample_file": {"path": SAMPLE_FILE, "size": SAMPLE_FILE_SIZE},
        "locks": locks,
        "recent_write_attempts": attempts,
    }


def _ensure_sample_file() -> None:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    p = Path(SAMPLE_FILE)
    if not p.exists():
        with open(p, "wb") as fh:
            fh.truncate(SAMPLE_FILE_SIZE)


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(title="Imposition Range-Lock Drill", version="1.0.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.on_event("startup")
def on_startup() -> None:
    """(Re)start handling: enter a fresh grace period over old held locks."""
    db.init_db()
    _ensure_sample_file()
    now = time.time()
    with db.transaction() as conn:
        # Held locks from the previous process life become reclaimable.
        # Reclaimable locks survive a second restart; released/expired stay
        # terminal and never come back.
        conn.execute(
            "UPDATE locks SET status = 'reclaimable', updated_at = ? "
            "WHERE status = 'held'",
            (now,),
        )
        waiting = db.reclaimable_count(conn)
        if waiting > 0:
            db.set_meta(
                conn, "grace_deadline", str(now + GRACE_PERIOD_SECONDS)
            )
        else:
            # Nothing to wait for: applications stay open.
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
def get_state():
    with db.get_conn() as conn:
        return _state_payload(conn)


@app.post("/api/locks", status_code=201)
def acquire_lock(req: LockRequest):
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.grace_active(conn, now):
            deadline = db.grace_deadline(conn)
            raise HTTPException(
                status_code=409,
                detail=(
                    "grace period active after restart: existing stations must "
                    f"reclaim their locks first ({max(0.0, deadline - now):.1f}s "
                    "remaining); new lock applications are refused"
                ),
            )
        clash = _overlapping_active_lock(conn, req.start, req.length)
        if clash is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"overlaps active lock #{clash['id']} "
                    f"[{clash['start']}, {clash['start'] + clash['length']}) "
                    f"held/reclaimable by station '{clash['station_id']}'"
                ),
            )
        cur = conn.execute(
            "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
            "VALUES(?, ?, ?, 'held', ?, ?)",
            (req.station_id, req.start, req.length, now, now),
        )
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (cur.lastrowid,)).fetchone()
        return _row_to_lock(row)


@app.post("/api/locks/{lock_id}/reclaim")
def reclaim_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["status"] == "held":
            if row["station_id"] == req.station_id:
                raise HTTPException(
                    status_code=409, detail=f"lock #{lock_id} is already held by you"
                )
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is currently held"
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409,
                detail=f"lock #{lock_id} was released and cannot be reclaimed",
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410,
                detail=(
                    f"grace period ended before reclaim: lock #{lock_id} expired "
                    "and its range may have been reallocated; late reclaim refused"
                ),
            )
        # status == reclaimable
        if not db.grace_active(conn, now):
            # Defensive: sweep should normally have marked it expired already.
            raise HTTPException(
                status_code=410,
                detail=f"grace period not active; lock #{lock_id} cannot be reclaimed",
            )
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not reclaim it"
                ),
            )
        conn.execute(
            "UPDATE locks SET status = 'held', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Early reopening: no more waiting locks -> grace period ends now.
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/locks/{lock_id}/release")
def release_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not release it"
                ),
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is already released"
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410, detail=f"lock #{lock_id} already expired"
            )
        was_reclaimable = row["status"] == "reclaimable"
        conn.execute(
            "UPDATE locks SET status = 'released', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Releasing the last waiting old lock also ends the grace period early.
        if was_reclaimable and db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/write")
def trial_write(req: WriteRequest):
    """Attempt to write a byte span; succeeds only under a covering valid lock."""
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute(
            "SELECT * FROM locks WHERE status = 'held' AND station_id = ? "
            "AND start <= ? AND (start + length) >= ? ORDER BY id LIMIT 1",
            (req.station_id, req.start, req.start + req.length),
        ).fetchone()
        if row is None:
            reason = (
                f"station '{req.station_id}' holds no valid lock covering "
                f"[{req.start}, {req.start + req.length}); write refused"
            )
            conn.execute(
                "INSERT INTO write_attempts(lock_id, station_id, start, length, "
                "success, reason, created_at) VALUES(NULL, ?, ?, ?, 0, ?, ?)",
                (req.station_id, req.start, req.length, reason, now),
            )
            raise HTTPException(status_code=403, detail=reason)

        pattern = (req.pattern or req.station_id)
        filler = pattern.encode("utf-8", errors="replace")[:32] or b"X"
        payload = (filler * ((req.length // len(filler)) + 1))[: req.length]
        with open(SAMPLE_FILE, "r+b") as fh:
            fh.seek(req.start)
            fh.write(payload)
        conn.execute(
            "INSERT INTO write_attempts(lock_id, station_id, start, length, "
            "success, reason, created_at) VALUES(?, ?, ?, ?, 1, ?, ?)",
            (
                row["id"],
                req.station_id,
                req.start,
                req.length,
                f"written under lock #{row['id']}",
                now,
            ),
        )
        return JSONResponse(
            status_code=200,
            content={
                "success": True,
                "lock_id": row["id"],
                "station_id": req.station_id,
                "start": req.start,
                "length": req.length,
                "bytes_written": req.length,
            },
        )
