"""
End-to-end test of the GitHub Actions collector on a simulated feed.

A fake GBFS feed with rotating bike ids, real rentals, a van batch, GPS
flicker and a stockout is run through three poll_batch.py batches (with a
scheduler gap between them, state carried in a file), then loaded with
analysis/build_duckdb.py.

Run:  python -m pytest tests/test_collector.py -q
"""

import gzip
import json
import random
import string
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "collector"))
sys.path.insert(0, str(ROOT / "analysis"))
sys.path.insert(0, str(ROOT / "ingestion"))

import poll_batch  # noqa: E402

STATIONS = [
    {"station_id": "MA1", "name": "Paradeplatz", "lat": 49.4875, "lon": 8.4660, "region_id": "195", "capacity": 10},
    {"station_id": "MA2", "name": "Hauptbahnhof", "lat": 49.4794, "lon": 8.4699, "region_id": "195", "capacity": 20},
    {"station_id": "MA3", "name": "Uni Schloss", "lat": 49.4836, "lon": 8.4622, "region_id": "195", "capacity": 10},
    {"station_id": "LU1", "name": "LU Berliner Platz", "lat": 49.4787, "lon": 8.4428, "region_id": "266", "capacity": 10},
    {"station_id": "KL1", "name": "Kaiserslautern Hbf", "lat": 49.4363, "lon": 7.7680, "region_id": "398", "capacity": 10},
]
REGIONS = [{"region_id": r, "name": n} for r, n in
           [("195", "Mannheim"), ("266", "Ludwigshafen"), ("398", "Kaiserslautern")]]
POS = {s["station_id"]: (s["lat"], s["lon"]) for s in STATIONS}


def rid(rng):
    return "".join(rng.choices(string.ascii_letters + string.digits, k=32))


class SimFeed:
    """Feed whose snapshot only changes when the clock crosses a minute."""

    version = "2.3"

    def __init__(self, clock):
        self.clock = clock
        self.rng = random.Random(7)
        self.bikes = []
        for sid, n in [("MA1", 4), ("MA2", 8), ("MA3", 1), ("LU1", 5), ("KL1", 5)]:
            for _ in range(n):
                self.bikes.append(self._mk(sid))
        self.riding = []          # (return_minute, dest_station, vtype)
        self.minute = None
        self.script = {}          # minute offset -> callable

    def _mk(self, sid, lat=None, lon=None):
        la, lo = POS[sid] if sid else (lat, lon)
        return {"bike_id": rid(self.rng), "lat": la, "lon": lo, "station_id": sid,
                "vehicle_type_id": "196", "is_reserved": False, "is_disabled": False}

    def rent(self, sid, dest, ride_min):
        for b in self.bikes:
            if b["station_id"] == sid:
                self.bikes.remove(b)
                self.riding.append((self.minute + ride_min, dest))
                return

    def _advance(self):
        m = int(self.clock() // 60)
        if self.minute is None:
            self.minute = self.m0 = m
        while self.minute < m:
            self.minute += 1
            off = self.minute - self.m0
            if off in self.script:
                self.script[off](self)
            for r in [r for r in self.riding if r[0] <= self.minute]:
                self.riding.remove(r)
                self.bikes.append(self._mk(r[1]))        # returned under a NEW id

    def get(self, name):
        self._advance()
        ts = self.minute * 60
        if name == "station_information":
            return {"data": {"stations": STATIONS}}
        if name == "system_regions":
            return {"data": {"regions": REGIONS}}
        if name == "free_bike_status":
            return {"last_updated": ts, "data": {"bikes": [dict(b) for b in self.bikes]}}
        if name == "station_status":
            c = {}
            for b in self.bikes:
                if b["station_id"]:
                    c[b["station_id"]] = c.get(b["station_id"], 0) + 1
            return {"last_updated": ts, "data": {"stations": [
                {"station_id": s["station_id"], "num_bikes_available": c.get(s["station_id"], 0),
                 "num_docks_available": 5, "is_installed": True, "is_renting": True,
                 "is_returning": True, "last_reported": ts} for s in STATIONS]}}
        raise poll_batch.FeedError(name)


def flicker(feed, sid="MA2", on=True):
    if on:
        b = next(b for b in feed.bikes if b["station_id"] == sid)
    else:
        b = next(b for b in feed.bikes if b.get("_f"))
    if on:
        b["_f"] = True
        b["station_id"], b["lat"] = None, b["lat"] + 0.0015     # ~170 m GPS fix
    else:
        b["station_id"], b["lat"] = sid, POS[sid][0]


def run_batches(tmp: Path):
    t = {"now": 1_800_000_000.0}
    clock = lambda: t["now"]          # noqa: E731
    def sleep(s):
        t["now"] += s
    feed = SimFeed(clock)
    feed.script = {
        2: lambda f: f.rent("MA2", "MA1", 6),        # MA2 -> MA1, 6 min
        3: lambda f: f.rent("MA3", "LU1", 9),        # MA3 -> LU1 (cross-border), MA3 empties
        4: lambda f: flicker(f, on=True),
        5: lambda f: flicker(f, on=False),
        20: lambda f: [f.rent("MA2", "MA1", 4) for _ in range(4)],   # van: 4 at once
        33: lambda f: f.rent("MA1", "MA3", 5),       # refills MA3 at minute 38
    }
    files = []
    for i in range(3):
        args = SimpleNamespace(duration=12 * 60, out=str(tmp / "out"), state=str(tmp / "state.json.gz"),
                               run_id=f"r{i}", raw_ids=False)
        files.append(poll_batch.run(args, client=feed, sleep=sleep, clock=clock))
        t["now"] += 4 * 60            # scheduler gap between runs
    return files


def rows(path):
    with gzip.open(path, "rt") as fh:
        return [json.loads(line) for line in fh]


def test_end_to_end(tmp_path):
    files = run_batches(tmp_path)
    assert all(f and f.exists() for f in files)
    assert all("/data/" in str(f) and f.name.endswith(".jsonl.gz") for f in files)
    r0, r1 = rows(files[0]), rows(files[1])
    types0 = {r["type"] for r in r0}
    assert {"batch", "poll", "station_meta", "station_key", "bike_key", "dep", "arr"} <= types0
    assert "bike_key" not in {r["type"] for r in r1}              # daily keyframe only once
    assert not any(r.get("baseline") for r in r1 if r["type"] == "poll")   # state carried over
    assert all(r.get("zone") != "other" for r in r0 if "zone" in r)          # KL filtered out
    assert not any(r["type"] == "mov" for r in r0)                # flicker ignored
    polls = [r["ts"] for f in files for r in rows(f) if r["type"] == "poll"]
    assert len(polls) == len(set(polls))                          # no duplicate snapshots

    import build_duckdb as B
    import duckdb
    con = duckdb.connect(str(tmp_path / "t.duckdb"))
    B.load(con, tmp_path / "out" / "data", None)
    con.execute(B.VIEWS)
    B.pair_trips(con)
    con.execute(B.FLEET_VIEW)
    closed = con.execute("""SELECT start_station, end_station, match_method, rebalance_suspect,
                                   is_cross_border FROM inferred_trips WHERE status='closed'
                            ORDER BY start_ts""").fetchall()
    assert ("MA2", "MA1", "id_rotation", False, False) in closed
    assert ("MA3", "LU1", "id_rotation", False, True) in closed
    assert sum(1 for c in closed if c[3]) == 4                    # van batch flagged
    so = con.execute("SELECT station, duration_s FROM stockouts WHERE station='MA3'").fetchall()
    assert so and so[0][1] == 35 * 60, so                          # empty minute 3 -> 38
    for v in ["polls", "coverage_hourly", "stations", "station_status", "stockouts_open",
              "station_hourly", "station_daily", "fleet_daily", "idle_bikes", "moves"]:
        con.execute(f"SELECT * FROM {v}").fetchall()
    B.summary(con)


if __name__ == "__main__":
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        test_end_to_end(Path(d))
        print("ok test_end_to_end")
