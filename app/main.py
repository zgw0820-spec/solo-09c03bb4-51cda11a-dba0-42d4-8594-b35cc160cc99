"""FastAPI drill page: byte-range locks on a shared NFS-style job index.

Scenario (printing-shop imposition stations):
  * stations acquire / release / reclaim byte-range locks on one sample file;
  * a trial write is allowed only when a *valid* lock held by that station
    fully covers the requested byte range;
  * a station that cannot get a lock can join a persistent waiting room
    (queue) and later withdraw its own still-waiting application;
  * a lock is only handed out when the requested range is entirely idle and
    no earlier waiting application overlaps it -- a direct application must
    also yield to overlapping waiting applications;
  * releasing a lock, withdrawing an application or the end of a restart
    grace period triggers automatic allocation, driven by the server (a
    background tick) and not by an open browser page;
  * after a service restart, previously held locks enter a grace period and
    can only be reclaimed by their original station; fresh grants are
    deferred while the period is active, but stations may keep queueing;
  * a second restart inside the grace period preserves reclaimable locks and
    the queue order, and does not bring released ones back;
  * when every old lock is reclaimed or released, the period ends early;
  * when the deadline passes, un-reclaimed ranges are reallocatable and late
    reclaims are refused;
  * a granted queue application is linked to exactly one lock.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from contextlib import asynccontextmanager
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
# How often the server checks whether a grace period ended / a queued
# application can be granted.  Keeps allocation independent of the web page.
HOUSEKEEPING_INTERVAL = float(os.environ.get("HOUSEKEEPING_INTERVAL", "0.5"))
# Number of finished (granted/withdrawn) applications the state endpoint keeps
# visible alongside all still-waiting ones.
HISTORY_APPLICATIONS = int(os.environ.get("HISTORY_APPLICATIONS", "50"))

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
log = logging.getLogger("lockdrill")


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class LockRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)
    # When the range is busy (or an older waiting application overlaps it),
    # enqueue instead of failing with 409.
    queue_if_busy: bool = False


class QueueRequest(BaseModel):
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


def _row_to_application(row) -> dict:
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "start": row["start"],
        "length": row["length"],
        "end": row["start"] + row["length"],
        "status": row["status"],
        "lock_id": row["lock_id"],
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


def _ranges_overlap(a_start: int, a_len: int, b_start: int, b_len: int) -> bool:
    return a_start < b_start + b_len and b_start < a_start + a_len


def _overlapping_active_lock(conn, start: int, length: int, exclude_id: int | None = None):
    """Return an active (held/reclaimable) lock overlapping [start, start+length)."""
    end = start + length
    sql = (
        "SELECT * FROM locks WHERE status IN ('held', 'reclaimable') "
        "AND start < ? AND (start + length) > ? "
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql += "AND id != ? "
        params.append(exclude_id)
    sql += "ORDER BY id LIMIT 1"
    return conn.execute(sql, params).fetchone()


def _overlapping_waiting_application(conn, start: int, length: int,
                                     exclude_id: int | None = None):
    """Return the oldest waiting application overlapping the range."""
    end = start + length
    sql = (
        "SELECT * FROM lock_queue WHERE status = 'waiting' "
        "AND start < ? AND (start + length) > ? "
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql += "AND id != ? "
        params.append(exclude_id)
    sql += "ORDER BY id LIMIT 1"
    return conn.execute(sql, params).fetchone()


def _enqueue(conn, station_id: str, start: int, length: int, now: float):
    """Insert a waiting application and immediately try to satisfy the queue."""
    cur = conn.execute(
        "INSERT INTO lock_queue(station_id, start, length, status, lock_id, "
        "created_at, updated_at) VALUES(?, ?, ?, 'waiting', NULL, ?, ?)",
        (station_id, start, length, now, now),
    )
    _grant_eligible(conn, now)
    return conn.execute(
        "SELECT * FROM lock_queue WHERE id = ?", (cur.lastrowid,)
    ).fetchone()


def _grant_eligible(conn, now: float | None = None) -> list[dict]:
    """Hand out locks to queued applications that are safe to satisfy.

    Applications are considered strictly by queue id.  An application gets a
    lock only when:
      * no restart grace period is active (queueing is allowed, grants are
        deferred until the period ends), and
      * its whole range is free of active (held/reclaimable) locks, and
      * no *earlier* still-waiting application overlaps its range.

    The grant is recorded on the queue row (``lock_id``) and enforced by a
    unique index, so one application can never produce a second lock.
    """
    if now is None:
        now = time.time()
    if db.grace_active(conn, now):
        return []

    waiting = conn.execute(
        "SELECT * FROM lock_queue WHERE status = 'waiting' ORDER BY id"
    ).fetchall()
    earlier_unserved: list = []
    granted: list[dict] = []
    for row in waiting:
        if any(
            _ranges_overlap(row["start"], row["length"], e["start"], e["length"])
            for e in earlier_unserved
        ):
            earlier_unserved.append(row)
            continue
        if _overlapping_active_lock(conn, row["start"], row["length"]) is not None:
            earlier_unserved.append(row)
            continue

        cur = conn.execute(
            "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
            "VALUES(?, ?, ?, 'held', ?, ?)",
            (row["station_id"], row["start"], row["length"], now, now),
        )
        lock_id = cur.lastrowid
        updated = conn.execute(
            "UPDATE lock_queue SET status = 'granted', lock_id = ?, updated_at = ? "
            "WHERE id = ? AND status = 'waiting'",
            (lock_id, now, row["id"]),
        )
        if updated.rowcount != 1:  # defensive: unique index also guards this
            conn.execute("DELETE FROM locks WHERE id = ?", (lock_id,))
            earlier_unserved.append(row)
            continue
        granted.append(
            {
                "queue_id": row["id"],
                "lock_id": lock_id,
                "station_id": row["station_id"],
                "start": row["start"],
                "length": row["length"],
            }
        )
    return granted


def _housekeeping(now: float | None = None) -> list[dict]:
    """Expire grace-period leftovers, then satisfy every eligible applicant."""
    if now is None:
        now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.reclaimable_count(conn) == 0:
            # Nothing left to wait for: no grace period (also avoids stale
            # deadlines lingering after an expiry sweep).
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        return _grant_eligible(conn, now)


def _needs_attention(now: float | None = None) -> bool:
    """Cheap read-only check so idle ticks do not open write transactions."""
    if now is None:
        now = time.time()
    with db.get_conn() as conn:
        reclaimable = db.reclaimable_count(conn)
        waiting = conn.execute(
            "SELECT COUNT(*) AS n FROM lock_queue WHERE status = 'waiting'"
        ).fetchone()["n"]
        if db.grace_active(conn, now):
            # Grants are deferred until the deadline; nothing to do before it.
            return False
        if reclaimable > 0:
            # Deadline passed (or no deadline): expire the leftovers.
            return True
        if waiting > 0:
            return True
        # Stale deadline left behind by an expiry sweep.
        return db.grace_deadline(conn) is not None


def _queue_payload(conn, row) -> dict:
    payload = _row_to_application(row)
    payload["lock"] = None
    payload["position"] = None
    if row["status"] == "waiting":
        earlier = conn.execute(
            "SELECT COUNT(*) AS n FROM lock_queue WHERE status = 'waiting' AND id < ?",
            (row["id"],),
        ).fetchone()["n"]
        payload["position"] = earlier + 1
    if row["lock_id"] is not None:
        lock_row = conn.execute(
            "SELECT * FROM locks WHERE id = ?", (row["lock_id"],)
        ).fetchone()
        if lock_row is not None:
            payload["lock"] = _row_to_lock(lock_row)
    return payload


def _state_payload(conn) -> dict:
    now = time.time()
    deadline = db.grace_deadline(conn)
    active = db.grace_active(conn, now)
    locks = [
        _row_to_lock(r)
        for r in conn.execute("SELECT * FROM locks ORDER BY id").fetchall()
    ]
    queue_rows = conn.execute("SELECT * FROM lock_queue ORDER BY id").fetchall()
    applications = []
    waiting_position = 0
    for row in queue_rows:
        item = _row_to_application(row)
        if row["status"] == "waiting":
            waiting_position += 1
            item["position"] = waiting_position
        else:
            item["position"] = None
        applications.append(item)
    # Keep the waiting list complete; show the latest finished applications
    # (granted/withdrawn) so the page can still look up what a request got.
    finished = [a for a in applications if a["status"] != "waiting"]
    waiting_apps = [a for a in applications if a["status"] == "waiting"]
    shown = waiting_apps + finished[-HISTORY_APPLICATIONS:]
    shown.sort(key=lambda a: a["id"])
    waiting_count = len(waiting_apps)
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
        "waiting_queue": {
            "count": waiting_count,
            "applications": shown,
            "finished_shown": len(finished[-HISTORY_APPLICATIONS:]),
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
# Startup / background housekeeping
# ---------------------------------------------------------------------------

def on_startup() -> None:
    """(Re)start handling: enter a fresh grace period over old held locks."""
    db.init_db()
    _ensure_sample_file()
    now = time.time()
    with db.transaction() as conn:
        # Held locks from the previous process life become reclaimable.
        # Reclaimable locks survive a second restart; released/expired stay
        # terminal and never come back.  Waiting applications keep their ids,
        # hence their queue order, across the restart.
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
        # If no grace period is in force, queued applications may be served
        # right away (their order is the persisted queue order).
        _grant_eligible(conn, now)


async def _housekeeping_loop() -> None:
    """Server-side allocation: works even when no browser is open."""
    while True:
        await asyncio.sleep(HOUSEKEEPING_INTERVAL)
        try:
            if await asyncio.to_thread(_needs_attention):
                await asyncio.to_thread(_housekeeping)
        except Exception:  # pragma: no cover - keep the ticker alive
            log.exception("background housekeeping tick failed")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    on_startup()
    task = asyncio.create_task(_housekeeping_loop())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(title="Imposition Range-Lock Drill", version="1.1.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
def get_state():
    # Ensure grace expiry / queue allocation are reflected even before the
    # next background tick (the tick also runs without any page open).
    _housekeeping()
    with db.get_conn() as conn:
        return _state_payload(conn)


@app.post("/api/locks", status_code=201)
def acquire_lock(req: LockRequest):
    _validate_range(req.start, req.length)
    now = time.time()
    blocked_reason: str | None = None
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        # Older waiting applications get first pick of anything that just
        # became free; a direct request must not jump ahead of them.
        _grant_eligible(conn, now)

        if db.grace_active(conn, now):
            deadline = db.grace_deadline(conn)
            blocked_reason = (
                "grace period active after restart: existing stations must "
                f"reclaim their locks first ({max(0.0, (deadline or now) - now):.1f}s "
                "remaining); new locks are deferred (you may still queue)"
            )
        else:
            clash = _overlapping_active_lock(conn, req.start, req.length)
            waiter = _overlapping_waiting_application(conn, req.start, req.length)
            if clash is not None:
                blocked_reason = (
                    f"overlaps active lock #{clash['id']} "
                    f"[{clash['start']}, {clash['start'] + clash['length']}) "
                    f"held/reclaimable by station '{clash['station_id']}'"
                )
            elif waiter is not None:
                blocked_reason = (
                    f"overlaps earlier waiting application #{waiter['id']} "
                    f"[{waiter['start']}, {waiter['start'] + waiter['length']}) "
                    f"from station '{waiter['station_id']}'; direct applications "
                    "must yield to the queue"
                )

        if blocked_reason is not None:
            if req.queue_if_busy:
                row = _enqueue(conn, req.station_id, req.start, req.length, now)
                return JSONResponse(
                    status_code=202,
                    content={
                        "queued": row["status"] == "waiting",
                        "reason": blocked_reason,
                        "application": _queue_payload(conn, row),
                    },
                )
            # Leave the transaction cleanly (committing any earlier queue
            # grants) and refuse outside it.
        else:
            cur = conn.execute(
                "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
                "VALUES(?, ?, ?, 'held', ?, ?)",
                (req.station_id, req.start, req.length, now, now),
            )
            row = conn.execute(
                "SELECT * FROM locks WHERE id = ?", (cur.lastrowid,)
            ).fetchone()
            return _row_to_lock(row)

    raise HTTPException(status_code=409, detail=blocked_reason)


@app.post("/api/queue", status_code=202)
def join_queue(req: QueueRequest):
    """Persistently queue an application; never conflicts with other ranges."""
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        row = _enqueue(conn, req.station_id, req.start, req.length, now)
        return JSONResponse(
            status_code=202,
            content={
                "queued": row["status"] == "waiting",
                "application": _queue_payload(conn, row),
            },
        )


@app.post("/api/queue/{application_id}/withdraw")
def withdraw_application(application_id: int, req: ReclaimRequest):
    """Withdraw one's own still-waiting application; may unblock later ones."""
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute(
            "SELECT * FROM lock_queue WHERE id = ?", (application_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(
                status_code=404, detail=f"application #{application_id} not found"
            )
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"application #{application_id} belongs to station "
                    f"'{row['station_id']}'; station '{req.station_id}' may not "
                    "withdraw it"
                ),
            )
        if row["status"] != "waiting":
            raise HTTPException(
                status_code=409,
                detail=(
                    f"application #{application_id} is '{row['status']}' and can "
                    "no longer be withdrawn"
                    + (f"; its lock is #{row['lock_id']}" if row["lock_id"] else "")
                ),
            )
        conn.execute(
            "UPDATE lock_queue SET status = 'withdrawn', updated_at = ? "
            "WHERE id = ? AND status = 'waiting'",
            (now, application_id),
        )
        granted = _grant_eligible(conn, now)
        new_row = conn.execute(
            "SELECT * FROM lock_queue WHERE id = ?", (application_id,)
        ).fetchone()
        return {
            "application": _queue_payload(conn, new_row),
            "granted": granted,
        }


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
        # Early reopening: no more waiting locks -> grace period ends now, and
        # queued applications become eligible.
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        granted = _grant_eligible(conn, now)
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        payload = _row_to_lock(new_row)
        payload["granted"] = granted
        return payload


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
        # The freed range is offered to the queue right away.
        granted = _grant_eligible(conn, now)
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        payload = _row_to_lock(new_row)
        payload["granted"] = granted
        return payload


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
