"""Self test for the persistent waiting room (queue) extension.

Covers the acceptance points of the change:
  * whole-range idle + no earlier overlapping waiter -> immediate grant;
  * a direct application must yield to an overlapping waiting application;
  * allocation triggered by release / withdraw / grace end, server side,
    without any browser polling;
  * queueing allowed during the grace period, grants deferred until it ends;
  * restart preserves queue order; one application yields exactly one lock;
  * a lock produced by a queue grant can be released/written like any other.

Run:  PYTHONPATH=. python3 tests/queue_selftest.py
"""
from __future__ import annotations

import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TMP = Path(tempfile.mkdtemp(prefix="lockqueue-test-"))
DATA_A = TMP / "data_inproc"
DATA_B = TMP / "data_subproc"
DATA_A.mkdir()
DATA_B.mkdir()

os.environ["DATA_DIR"] = str(DATA_B)
os.environ["LOCK_DB_PATH"] = str(DATA_B / "locks.db")
os.environ["SAMPLE_FILE"] = str(DATA_B / "sample.bin")
os.environ["GRACE_PERIOD_SECONDS"] = "60"
os.environ["SAMPLE_FILE_SIZE"] = "1048576"
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app import database as db  # noqa: E402
from app import main  # noqa: E402
from app.main import app  # noqa: E402

db.DB_PATH = str(DATA_A / "locks.db")
main.DATA_DIR = str(DATA_A)
main.SAMPLE_FILE = str(DATA_A / "sample.bin")
SAMPLE_FILE = main.SAMPLE_FILE

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def expect_error(resp, status: int, name: str) -> None:
    check(name, resp.status_code == status, f"got {resp.status_code} {resp.text}")


def db_snapshot(queue_rows: bool = True) -> list[tuple]:
    """Read the SQLite file directly -- proves server-side (not page) work."""
    conn = sqlite3.connect(f"file:{DATA_B / 'locks.db'}?mode=ro", uri=True)
    try:
        if queue_rows:
            return conn.execute(
                "SELECT id, station_id, start, length, status, lock_id "
                "FROM lock_queue ORDER BY id"
            ).fetchall()
        return conn.execute(
            "SELECT id, station_id, start, length, status FROM locks ORDER BY id"
        ).fetchall()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Suite A: in-process queue semantics
# ---------------------------------------------------------------------------

def suite_in_process() -> None:
    print("== Suite A: waiting-room semantics (in process) ==")
    with TestClient(app) as c:
        # --- idle whole range -> immediate grant ---------------------------
        r = c.post("/api/queue", json={"station_id": "A", "start": 0, "length": 100})
        check("queue on fully idle range is granted at once",
              r.status_code == 202 and r.json()["application"]["status"] == "granted"
              and r.json()["application"]["lock_id"] is not None, r.text)
        lock_a1 = r.json()["application"]["lock_id"]

        # --- queue while the range is busy ---------------------------------
        r = c.post("/api/queue", json={"station_id": "B", "start": 50, "length": 100})
        app_b = r.json()["application"]
        check("busy range -> application waits",
              app_b["status"] == "waiting" and app_b["lock_id"] is None, r.text)
        check("waiting position reported", app_b["position"] == 1, r.text)

        # --- direct application must yield to overlapping waiter -----------
        expect_error(
            c.post("/api/locks", json={"station_id": "C", "start": 120, "length": 20}),
            409, "direct application overlapping earlier waiter refused",
        )

        # --- direct application into a different idle gap is fine ----------
        r = c.post("/api/locks", json={"station_id": "C", "start": 300, "length": 50})
        check("direct application on unrelated idle range accepted",
              r.status_code == 201, r.text)
        lock_c = r.json()["id"]

        # --- queue_if_busy -> 202 waiting ----------------------------------
        r = c.post("/api/locks", json={
            "station_id": "D", "start": 60, "length": 20, "queue_if_busy": True,
        })
        check("queue_if_busy turns a 409 into a queued 202",
              r.status_code == 202 and r.json()["queued"] is True
              and r.json()["application"]["status"] == "waiting", r.text)
        app_d = r.json()["application"]["id"]

        # --- strict order: D overlaps B and may not jump ahead -------------
        r = c.post(f"/api/locks/{lock_a1}/release", json={"station_id": "A"})
        granted = r.json().get("granted", [])
        check("release hands the range to the earliest overlapping waiter",
              [g["queue_id"] for g in granted] == [app_b["id"]], r.text)
        check("granted waiter points at one new lock",
              granted and granted[0]["lock_id"] is not None, r.text)
        lock_b = granted[0]["lock_id"] if granted else None
        st = c.get("/api/state").json()
        by_id = {a["id"]: a for a in st["waiting_queue"]["applications"]}
        check("later overlapping waiter stays waiting",
              by_id[app_d]["status"] == "waiting", str(by_id[app_d]))
        check("granted application linked to the created lock",
              by_id[app_b["id"]]["lock_id"] == lock_b)

        # --- the granted lock behaves like a normal held lock -------------
        r = c.post("/api/write", json={
            "station_id": "B", "start": 60, "length": 40, "pattern": "B",
        })
        check("write under queue-granted lock succeeds", r.status_code == 200, r.text)

        # --- withdraw frees the next applicant automatically ---------------
        r = c.post(f"/api/queue/{app_d}/withdraw", json={"station_id": "D"})
        check("own waiting application withdrawn",
              r.status_code == 200 and r.json()["application"]["status"] == "withdrawn"
              and r.json()["granted"] == [], r.text)
        expect_error(
            c.post(f"/api/queue/{app_d}/withdraw", json={"station_id": "D"}),
            409, "second withdraw of the same application refused",
        )

        # --- direct request yields even to a waiter blocked by a lock ------
        r = c.post("/api/queue", json={"station_id": "F", "start": 300, "length": 100})
        app_f = r.json()["application"]
        check("waiter overlaps C's lock and waits",
              app_f["status"] == "waiting", r.text)
        expect_error(
            c.post("/api/locks", json={"station_id": "C", "start": 380, "length": 10}),
            409, "direct request on an idle sub-range still yields to the waiter",
        )

        # --- withdrawal of the only blocker grants the next waiter ---------
        r = c.post("/api/queue", json={"station_id": "G", "start": 380, "length": 10})
        app_g = r.json()["application"]
        check("later waiter overlapping F waits", app_g["status"] == "waiting", r.text)
        r = c.post(f"/api/queue/{app_f['id']}/withdraw", json={"station_id": "F"})
        granted = r.json()["granted"]
        check("withdrawing the blocker grants the next applicant",
              [g["queue_id"] for g in granted] == [app_g["id"]], r.text)
        r = c.post("/api/write", json={"station_id": "G", "start": 380, "length": 5})
        check("write under the grant made by withdrawal succeeds",
              r.status_code == 200, r.text)

        # --- wrong station cannot withdraw ---------------------------------
        r = c.post("/api/queue", json={"station_id": "H", "start": 50, "length": 10})
        app_h = r.json()["application"]
        check("application blocked by B's held lock waits",
              app_h["status"] == "waiting", r.text)
        expect_error(
            c.post(f"/api/queue/{app_h['id']}/withdraw", json={"station_id": "Z"}),
            403, "withdraw by another station refused",
        )
        expect_error(
            c.post("/api/queue/99999/withdraw", json={"station_id": "Z"}),
            404, "withdraw of unknown application refused",
        )

        # --- one application -> exactly one lock ---------------------------
        state = c.get("/api/state").json()
        granted_apps = [
            a for a in state["waiting_queue"]["applications"] if a["status"] == "granted"
        ]
        lock_ids = [a["lock_id"] for a in granted_apps]
        check("no granted application lacks a lock",
              all(x is not None for x in lock_ids))
        check("each granted application has its own lock",
              len(lock_ids) == len(set(lock_ids)), str(lock_ids))
        check("waiting count matches queue", state["waiting_queue"]["count"] == sum(
            1 for a in state["waiting_queue"]["applications"] if a["status"] == "waiting"))


# ---------------------------------------------------------------------------
# Suite B: grace period + persistence across real restarts
# ---------------------------------------------------------------------------

def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, port: int, grace: str):
        self.port = port
        env = os.environ.copy()
        env["GRACE_PERIOD_SECONDS"] = grace
        env["PYTHONPATH"] = str(ROOT)
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=10)

    def wait_up(self, timeout: float = 20) -> None:
        deadline = time.time() + timeout
        with self.client() as c:
            while time.time() < deadline:
                try:
                    if c.get("/api/state").status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                time.sleep(0.2)
        out = self.proc.stdout.read() if self.proc.stdout else ""
        raise RuntimeError(f"server did not start; output:\n{out}")

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def suite_subprocess() -> None:
    print("== Suite B: grace + restart persistence (real uvicorn, 3s grace) ==")
    port = free_port()

    # -- life #1: held lock, a waiting application, an idle grant -----------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 100})
            lock_a = r.json()["id"]
            r = c.post("/api/queue", json={"station_id": "B", "start": 20, "length": 30})
            app_b = r.json()["application"]
            check("life#1: blocked application waits on the busy range",
                  app_b["status"] == "waiting", r.text)
            r = c.post("/api/queue", json={"station_id": "C", "start": 500, "length": 50})
            check("life#1: idle-range application granted immediately",
                  r.json()["application"]["status"] == "granted", r.text)
            lock_c = r.json()["application"]["lock_id"]
            c.post(f"/api/locks/{lock_c}/release", json={"station_id": "C"})
    finally:
        srv.stop()

    # -- life #2: restart, queueing in grace, grant after early reopen ------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            check("life#2: grace active after restart", st["grace"]["active"] is True)
            apps = {a["id"]: a for a in st["waiting_queue"]["applications"]}
            check("life#2: waiting application persisted across restart",
                  apps[app_b["id"]]["status"] == "waiting", str(apps.get(app_b["id"])))
            r = c.post("/api/queue", json={"station_id": "D", "start": 700, "length": 10})
            app_d = r.json()["application"]
            check("life#2: queueing allowed during grace",
                  app_d["status"] == "waiting", r.text)
            r = c.post("/api/queue", json={"station_id": "E", "start": 1, "length": 5})
            app_e = r.json()["application"]
            check("life#2: grants deferred while grace active",
                  app_e["status"] == "waiting", r.text)
            expect_error(
                c.post("/api/locks", json={"station_id": "X", "start": 900, "length": 10}),
                409, "life#2: direct application still refused during grace",
            )
            # Original station reclaims its lock -> grace ends early ->
            # queued idle ranges are served (queue order persisted).
            r = c.post(f"/api/locks/{lock_a}/reclaim", json={"station_id": "A"})
            check("life#2: reclaim returns the old lock", r.status_code == 200, r.text)
            st = c.get("/api/state").json()
            apps = {a["id"]: a for a in st["waiting_queue"]["applications"]}
            check("life#2: grace ends when the last old lock is reclaimed",
                  st["grace"]["active"] is False, str(st["grace"]))
            check("life#2: queued idle range granted after grace end",
                  apps[app_d["id"]]["status"] == "granted", str(apps.get(app_d["id"])))
            check("life#2: queued range inside the reclaimed lock stays waiting",
                  apps[app_e["id"]]["status"] == "waiting", str(apps.get(app_e["id"])))
            # Release A's lock: both [20,50) and [1,6) become fully idle and
            # must be granted strictly in queue order.
            r = c.post(f"/api/locks/{lock_a}/release", json={"station_id": "A"})
            granted_order = [g["queue_id"] for g in r.json().get("granted", [])]
            check("life#2: releasing triggers queued grants in queue order",
                  granted_order == [app_b["id"], app_e["id"]], r.text)
            app_b_lock = next(
                g["lock_id"] for g in r.json()["granted"] if g["queue_id"] == app_b["id"]
            )
            st = c.get("/api/state").json()
            apps = {a["id"]: a for a in st["waiting_queue"]["applications"]}
            check("life#2: granted application carries its lock id",
                  apps[app_b["id"]]["lock_id"] == app_b_lock)
            check("life#2: second queued range granted its own lock",
                  apps[app_e["id"]]["lock_id"] is not None
                  and apps[app_e["id"]]["lock_id"] != app_b_lock, str(apps[app_e["id"]]))
            r = c.post("/api/write", json={"station_id": "B", "start": 25, "length": 10})
            check("life#2: write under queue-granted lock succeeds", r.status_code == 200)
    finally:
        srv.stop()

    # -- life #3: queue order persists; background grants after grace expiry
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            apps = {a["id"]: a for a in st["waiting_queue"]["applications"]}
            locks_of_apps = [a["lock_id"] for a in apps.values() if a["status"] == "granted"]
            check("life#3: granted applications keep their single lock",
                  len(locks_of_apps) == len(set(locks_of_apps)), str(locks_of_apps))
            waiting_ids = [a["id"] for a in st["waiting_queue"]["applications"]
                           if a["status"] == "waiting"]
            check("life#3: waiting applications keep their persisted order",
                  waiting_ids == sorted(waiting_ids), str(waiting_ids))
            # Queue an idle range during grace; it must not be granted yet.
            r = c.post("/api/queue", json={"station_id": "H", "start": 800, "length": 10})
            app_h = r.json()["application"]
            check("life#3: idle range queued but deferred during grace",
                  app_h["status"] == "waiting", r.text)

            # From here on: NO further HTTP request until after the deadline.
            # The server's own housekeeping must sweep the grace leftovers and
            # grant H's application -- a closed browser changes nothing.
            print("  ... waiting for grace expiry with no HTTP requests ...")
            time.sleep(4.5)
            rows = db_snapshot()
            row_h = next(r for r in rows if r[0] == app_h["id"])
            check("life#3: background task granted the queued application "
                  "without any web page", row_h[4] == "granted" and row_h[5] is not None,
                  str(row_h))
            lock_rows = {r[0]: r for r in db_snapshot(queue_rows=False)}
            check("life#3: re-held old lock expired by the background sweep",
                  lock_rows[app_b_lock][4] == "expired", str(lock_rows.get(app_b_lock)))

            # Now query the API: state must agree with the database.
            st = c.get("/api/state").json()
            apps = {a["id"]: a for a in st["waiting_queue"]["applications"]}
            check("life#3: API reports the background grant",
                  apps[app_h["id"]]["status"] == "granted", str(apps.get(app_h["id"])))
            check("life#3: one application still maps to one lock",
                  apps[app_h["id"]]["lock_id"] == row_h[5])
    finally:
        srv.stop()


if __name__ == "__main__":
    suite_in_process()
    suite_subprocess()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
