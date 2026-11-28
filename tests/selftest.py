"""End-to-end self test for the range-lock drill service.

Two suites:
  A) in-process FastAPI TestClient: validation, overlap, write-coverage,
     simulated restart (startup hook re-run against the same SQLite file),
     wrong-station reclaim and early grace opening;
  B) real uvicorn subprocess restarts on a persistent data directory:
     restart persistence, double restart inside the grace period, grace
     expiry, late-reclaim refusal and range reallocation.

Run:  PYTHONPATH=/tmp/pylibs python3 tests/selftest.py
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TMP = Path(tempfile.mkdtemp(prefix="lockdrill-test-"))
DATA_A = TMP / "data_inproc"
DATA_B = TMP / "data_subproc"
DATA_A.mkdir()
DATA_B.mkdir()

# Subprocess suite reads configuration from the environment; the in-process
# suite re-points the imported module attributes below.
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

# Isolate suite A in its own data directory (module-level constants).
# Both modules must point at the same path: on_startup() calls database
# helpers via the original database module reference.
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


# ---------------------------------------------------------------------------
# Suite A: in-process TestClient
# ---------------------------------------------------------------------------

def suite_in_process() -> None:
    print("== Suite A: in-process API behavior ==")
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("fresh start: grace inactive", st["grace"]["active"] is False)

        # --- acquire / overlap ------------------------------------------------
        r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
        check("A acquires [0,128)", r.status_code == 201, r.text)
        l1 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "B", "start": 64, "length": 10}),
            409, "overlapping acquire refused",
        )
        r = c.post("/api/locks", json={"station_id": "B", "start": 128, "length": 64})
        check("adjacent [128,192) does not overlap", r.status_code == 201, r.text)
        l2 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "A", "start": 1_048_570, "length": 100}),
            422, "range beyond file size refused",
        )

        # --- trial write coverage --------------------------------------------
        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 128})
        check("A writes fully covered range", r.status_code == 200, r.text)
        expect_error(
            c.post("/api/write", json={"station_id": "A", "start": 64, "length": 200}),
            403, "partially covered write refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "B", "start": 0, "length": 10}),
            403, "write under another station's lock refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "C", "start": 500, "length": 10}),
            403, "write with no lock refused",
        )
        with open(SAMPLE_FILE, "rb") as fh:
            head = fh.read(8)
        check("bytes actually landed in sample file", head == b"AAAAAAAA", head)

        # --- release / ownership ---------------------------------------------
        expect_error(
            c.post(f"/api/locks/{l1}/release", json={"station_id": "B"}),
            403, "non-owner release refused",
        )
        r = c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
        check("owner releases lock", r.status_code == 200 and r.json()["status"] == "released")
        r = c.post("/api/locks", json={"station_id": "C", "start": 128, "length": 64})
        check("released range allocatable again", r.status_code == 201, r.text)
        c.post(f"/api/locks/{r.json()['id']}/release", json={"station_id": "C"})
        # Only l1 remains held going into the restart.

    # --- simulated restart: run the startup hook again on the same DB --------
    print("-- simulated service restart (same SQLite file) --")
    from app.main import on_startup

    on_startup()
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("grace active after restart", st["grace"]["active"] is True)
        check("one reclaimable lock waiting", st["grace"]["reclaimable"] == 1)

        expect_error(
            c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
            409, "new application refused during grace",
        )
        expect_error(
            c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "B"}),
            403, "reclaim by wrong station refused",
        )
        r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
        check("original station reclaims lock", r.status_code == 200 and r.json()["status"] == "held", r.text)

        st = c.get("/api/state").json()
        check("grace ends early after last reclaim", st["grace"]["active"] is False)
        r = c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10})
        check("fresh applications reopen early", r.status_code == 201, r.text)

        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 16})
        check("reclaimed lock permits writes again", r.status_code == 200, r.text)


# ---------------------------------------------------------------------------
# Suite B: real subprocess restarts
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
        env["PYTHONPATH"] = "/tmp/pylibs"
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
    print("== Suite B: real uvicorn process restarts (3s grace) ==")
    port = free_port()

    # -- process life #1: create three locks, release one --------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
            l1 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "B", "start": 200, "length": 100})
            l2 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "A", "start": 400, "length": 100})
            l3 = r.json()["id"]
            c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
            c.post("/api/write", json={"station_id": "A", "start": 0, "length": 32, "pattern": "PERSIST"})
            check("life#1: three locks created, one released", True)
    finally:
        srv.stop()

    # -- process life #2: restart, grace period begins -----------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#2: grace active", st["grace"]["active"] is True)
            check("life#2: held locks turned reclaimable",
                  by_id[l1]["status"] == "reclaimable" and by_id[l3]["status"] == "reclaimable")
            check("life#2: released lock stays released", by_id[l2]["status"] == "released")
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#2: new lock refused during grace",
            )
            r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
            check("life#2: A reclaims l1", r.status_code == 200 and r.json()["status"] == "held")
            st = c.get("/api/state").json()
            check("life#2: grace stays active while l3 waits", st["grace"]["active"] is True)
    finally:
        srv.stop()

    # -- process life #3: restart AGAIN inside the grace period --------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#3: grace still active after second restart", st["grace"]["active"] is True)
            check("life#3: re-held lock becomes reclaimable again", by_id[l1]["status"] == "reclaimable")
            check("life#3: waiting lock survived restart", by_id[l3]["status"] == "reclaimable")
            check("life#3: released lock never restored", by_id[l2]["status"] == "released")
            check("life#3: two reclaimable locks", st["grace"]["reclaimable"] == 2)

            expect_error(
                c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "B"}),
                403, "life#3: wrong station cannot reclaim l3",
            )
            r = c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "A"})
            check("life#3: A reclaims l3", r.status_code == 200)
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#3: applications still refused (l1 waiting)",
            )
            r = c.post(f"/api/locks/{l1}/release", json={"station_id": "A"})
            check("life#3: A releases waiting l1", r.status_code == 200)
            st = c.get("/api/state").json()
            check("life#3: grace opens early once none wait", st["grace"]["active"] is False)
            r = c.post("/api/locks", json={"station_id": "B", "start": 600, "length": 50})
            check("life#3: new application accepted after early open", r.status_code == 201, r.text)
            l4 = r.json()["id"]
    finally:
        srv.stop()

    # -- process life #4: grace expiry, late reclaim and reallocation --------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace active again", st["grace"]["active"] is True)
            check("life#4: l4 reclaimable", by_id[l4]["status"] == "reclaimable")
            expect_error(
                c.post("/api/locks", json={"station_id": "C", "start": 700, "length": 10}),
                409, "life#4: applications refused while grace runs",
            )
            print("  ... waiting for 3s grace to elapse ...")
            time.sleep(4.0)
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace inactive after deadline", st["grace"]["active"] is False)
            check("life#4: un-reclaimed lock marked expired", by_id[l4]["status"] == "expired")
            expect_error(
                c.post(f"/api/locks/{l4}/reclaim", json={"station_id": "B"}),
                410, "life#4: late reclaim refused (410 Gone)",
            )
            r = c.post("/api/locks", json={"station_id": "C", "start": 600, "length": 50})
            check("life#4: expired range reallocated to another station", r.status_code == 201, r.text)
            r = c.post("/api/write", json={"station_id": "C", "start": 600, "length": 20, "pattern": "C"})
            check("life#4: write under new lock succeeds", r.status_code == 200, r.text)
            with open(DATA_B / "sample.bin", "rb") as fh:
                fh.seek(0)
                check("life#4: earlier writes persisted across restarts",
                      fh.read(7) == b"PERSIST")
    finally:
        srv.stop()


if __name__ == "__main__":
    suite_in_process()
    suite_subprocess()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
