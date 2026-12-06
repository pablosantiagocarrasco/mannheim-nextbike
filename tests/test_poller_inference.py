"""
Offline tests for poller.py inference, using a scripted fake feed.

Run:  python -m pytest tests/ -q      (or: python tests/test_poller_inference.py)

Scenarios: departure + rotated-id arrival, same-id return, feed glitch
(< 50 m), GPS flicker (one-poll jump), confirmed relocation, van batch,
stockout open/close, outage re-baseline, partial feed.
"""

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion"))

import poller as P  # noqa: E402
from gbfs_common import FeedError  # noqa: E402

# Two Mannheim stations ~0.95 km apart, one in Ludwigshafen across the Rhine.
STATIONS = [
    {"station_id": "A", "name": "MA Paradeplatz", "lat": 49.4875, "lon": 8.4660, "region_id": "195", "capacity": 10},
    {"station_id": "B", "name": "MA Hbf", "lat": 49.4794, "lon": 8.4699, "region_id": "195", "capacity": 10},
    {"station_id": "L", "name": "LU Berliner Platz", "lat": 49.4787, "lon": 8.4428, "region_id": "266", "capacity": 10},
]
REGIONS = [{"region_id": "195", "name": "Mannheim"}, {"region_id": "266", "name": "Ludwigshafen"}]
POS = {s["station_id"]: (s["lat"], s["lon"]) for s in STATIONS}


def bike(bid, station=None, lat=None, lon=None, vt="196"):
    if station:
        lat, lon = POS[station]
    return {"bike_id": bid, "lat": lat, "lon": lon, "station_id": station,
            "vehicle_type_id": vt, "is_reserved": False, "is_disabled": False}


class FakeClient:
    version = "2.3"

    def __init__(self):
        self.ts = 1_800_000_000
        self.bikes = []

    def step(self, bikes, dt=60):
        self.ts += dt
        self.bikes = bikes

    def get(self, name):
        if name == "station_information":
            return {"data": {"stations": STATIONS}}
        if name == "system_regions":
            return {"data": {"regions": REGIONS}}
        if name == "free_bike_status":
            return {"last_updated": self.ts, "data": {"bikes": self.bikes}}
        if name == "station_status":
            counts = {}
            for b in self.bikes:
                if b["station_id"]:
                    counts[b["station_id"]] = counts.get(b["station_id"], 0) + 1
            return {"last_updated": self.ts, "data": {"stations": [
                {"station_id": s["station_id"], "num_bikes_available": counts.get(s["station_id"], 0),
                 "num_docks_available": 0, "is_installed": True, "is_renting": True,
                 "is_returning": True, "last_reported": self.ts} for s in STATIONS]}}
        raise FeedError(name)


def make(tmp_path=None):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(P.SCHEMA)
    fc = FakeClient()
    p = P.Poller(conn, fc, max_gap_s=300, retention_days=0, archive_raw=False, all_regions=False)
    return conn, fc, p


def trips(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM inferred_trips ORDER BY trip_id")]


# Background bikes so the partial-feed guard never trips on tiny feeds.
FILL = [bike(f"fill{i}", "L") for i in range(10)]


def test_rotation_trip_A_to_B():
    conn, fc, p = make()
    fc.step(FILL + [bike("x1", "A"), bike("x2", "A")]); p.poll()          # baseline
    fc.step(FILL + [bike("x2", "A")]); p.poll()                            # x1 rented
    fc.step(FILL + [bike("x2", "A")], dt=240); p.poll()
    fc.step(FILL + [bike("x2", "A"), bike("NEW", "B")]); p.poll()          # returned at B, new id
    t = [t for t in trips(conn) if t["status"] == "closed"]
    assert len(t) == 1, trips(conn)
    t = t[0]
    assert t["match_method"] == "id_rotation"
    assert (t["start_station_id"], t["end_station_id"]) == ("A", "B")
    assert t["start_bike_id"] == "x1" and t["end_bike_id"] == "NEW"
    assert 900 < t["distance_m"] < 1000 and t["touches_mannheim"] == 1 and t["is_cross_border"] == 0


def test_same_id_cross_border_and_glitch():
    conn, fc, p = make()
    fc.step(FILL + [bike("y", "A"), bike("g", "B")]); p.poll()
    fc.step(FILL); p.poll()                                                # both vanish
    fc.step(FILL + [bike("g", "B")]); p.poll()                             # g back in place = glitch
    for _ in range(5):
        fc.step(FILL + [bike("g", "B")]); p.poll()                         # y still out
    fc.step(FILL + [bike("g", "B"), bike("y", "L")]); p.poll()             # y back in LU, same id
    by = {t["start_bike_id"]: t for t in trips(conn)}
    assert by["g"]["status"] == "discarded_drift"
    assert by["y"]["status"] == "closed" and by["y"]["match_method"] == "same_id"
    assert by["y"]["is_cross_border"] == 1 and by["y"]["end_zone"] == "ludwigshafen"


def test_gps_jitter_and_flicker_ignored_but_real_move_recorded():
    conn, fc, p = make()
    lat, lon = POS["A"]
    fc.step(FILL + [bike("f", lat=lat, lon=lon)]); p.poll()
    fc.step(FILL + [bike("f", lat=lat + 0.0002, lon=lon)]); p.poll()       # ~22 m jitter
    fc.step(FILL + [bike("f", lat=lat + 0.0015, lon=lon)]); p.poll()       # ~170 m flicker...
    fc.step(FILL + [bike("f", lat=lat, lon=lon)]); p.poll()                # ...and back
    assert trips(conn) == []
    fc.step(FILL + [bike("f", lat=lat + 0.005, lon=lon)]); p.poll()        # ~550 m, pending
    assert trips(conn) == []
    fc.step(FILL + [bike("f", lat=lat + 0.00502, lon=lon)]); p.poll()      # confirmed
    t = trips(conn)
    assert len(t) == 1 and t[0]["match_method"] == "continuous_move"
    assert 500 < t[0]["distance_m"] < 600


def test_van_batch_flagged():
    conn, fc, p = make()
    van = [bike(f"v{i}", "A") for i in range(4)]
    fc.step(FILL + van); p.poll()
    fc.step(FILL); p.poll()                                                # 4 leave A at once
    fc.step(FILL, dt=240); p.poll()
    fc.step(FILL + [bike(f"n{i}", "B") for i in range(4)]); p.poll()       # 4 new ids at B
    closed = [t for t in trips(conn) if t["status"] == "closed"]
    assert len(closed) == 4
    assert all(t["rebalance_suspect"] == 1 for t in closed)
    assert all("batch_departure:4" in t["rebalance_reason"] for t in closed)
    assert all("batch_arrival:4" in t["rebalance_reason"] for t in closed)


def test_stockout_open_close_and_censoring():
    conn, fc, p = make()
    fc.step(FILL + [bike("s", "A")]); p.poll()          # B already empty -> left-censored
    fc.step(FILL); p.poll()                             # A becomes empty
    fc.step(FILL + [bike("s2", "A")], dt=180); p.poll() # A refilled
    ev = {r["station_id"]: dict(r) for r in conn.execute("SELECT * FROM stockout_events WHERE station_id='A'")}
    assert ev["A"]["status"] == "closed" and ev["A"]["duration_s"] == 180 and ev["A"]["left_censored"] == 0
    b = dict(conn.execute("SELECT * FROM stockout_events WHERE station_id='B'").fetchone())
    assert b["status"] == "open" and b["left_censored"] == 1
    fc.step(FILL + [bike("s2", "A")], dt=3600); p.poll()  # outage -> close as right-censored
    b = dict(conn.execute("SELECT * FROM stockout_events WHERE station_id='B' ORDER BY event_id").fetchone())
    assert b["right_censored"] == 1 and b["status"] == "closed"


def test_outage_rebaselines_and_partial_feed_skipped():
    conn, fc, p = make()
    fc.step(FILL + [bike("o", "A")]); p.poll()
    fc.step(FILL); p.poll()                             # o departs -> open trip
    fc.step(FILL + [bike("o2", "B")], dt=1200); p.poll()  # 20 min gap: no inference
    st = [t["status"] for t in trips(conn)]
    assert st == ["expired"], st
    n_before = conn.execute("SELECT COUNT(*) FROM poll_log").fetchone()[0]
    fc.step(FILL[:3]); assert p.poll() is False         # 70 % of bikes vanished: skip
    assert conn.execute("SELECT COUNT(*) FROM poll_log").fetchone()[0] == n_before


def test_snapshots_only_study_area_and_restart_safe():
    conn, fc, p = make()
    far = bike("far", lat=49.44, lon=7.77)              # Kaiserslautern: zone 'other'
    fc.step(FILL + [bike("m", "A"), far]); p.poll()
    zones = {r[0] for r in conn.execute("SELECT DISTINCT zone FROM bike_snapshots")}
    assert zones == {"mannheim", "ludwigshafen"}
    # restart: new Poller on same DB continues without re-baselining
    p2 = P.Poller(conn, fc, max_gap_s=300, retention_days=0, archive_raw=False, all_regions=False)
    fc.step(FILL + [far]); p2.poll()
    assert conn.execute("SELECT baseline_reset FROM poll_log ORDER BY poll_ts DESC").fetchone()[0] == 0
    assert [t["status"] for t in trips(conn)] == ["open"]


if __name__ == "__main__":
    import inspect
    for name, fn in list(globals().items()):
        if name.startswith("test_") and inspect.isfunction(fn):
            fn()
            print("ok", name)
