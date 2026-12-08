"""
Tests for the offer & demand pipeline (analysis/offer_demand) on a small,
hand-built event stream in the collector's real format (see
collector/poll_batch.py). Every expected number below can be checked by hand.

Run:  python -m pytest tests/test_offer_demand.py -q
"""

import gzip
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from analysis.offer_demand import fleet, ingest, run, supply_demand, trips  # noqa: E402

# Monday 2026-12-07; Berlin is UTC+1 in December.
T0 = int(datetime(2026, 12, 7, 1, 0, tzinfo=timezone.utc).timestamp())   # 02:00 local
STATIONS = [
    ("A", "Paradeplatz", 49.4875, 8.4660, "195", "mannheim", 10),
    ("B", "Universität Schloss", 49.4828, 8.4633, "195", "mannheim", None),
    ("L", "LU Berliner Platz", 49.4787, 8.4428, "266", "ludwigshafen", 10),
]
POS = {s[0]: (s[2], s[3]) for s in STATIONS}


def build_rows():
    rows = [{"type": "batch", "ts": T0, "run": "t1", "duration_s": 99999}]
    # polls every 60 s from 02:00 to 09:00 local, with a 1-hour hole at 05:00-06:00
    polls = [T0 + 60 * i for i in range(0, 7 * 60 + 1) if not (180 <= i < 240)]
    prev = None
    for ts in polls:
        rows.append({"type": "poll", "ts": ts, "gap_s": None if prev is None else ts - prev,
                     "baseline": prev is None, "feed_bikes": 100, "study_bikes": 50, "dep": 0, "arr": 0})
        prev = ts
    start_bikes = {"A": 0, "B": 3, "L": 10}      # A starts empty, L starts full
    for sid, name, lat, lon, region, zone, cap in STATIONS:
        rows.append({"type": "station_meta", "ts": T0, "station": sid, "name": name, "lat": lat, "lon": lon,
                     "region": region, "zone": zone, "capacity": cap, "virtual": False})
        rows.append({"type": "station_key", "ts": T0, "station": sid, "zone": zone,
                     "bikes": start_bikes[sid], "docks": 0 if sid == "L" else 7,
                     "renting": True, "installed": True, "returning": True})
    # Station A: empty for exactly the first 60 minutes, then 3 bikes again.
    rows.append({"type": "station", "ts": T0 + 3600, "station": "A", "zone": "mannheim", "bikes": 3,
                 "docks": 7, "renting": True, "installed": True, "returning": True})
    # One parked bike that never moves (ghost watchlist candidate).
    rows.append({"type": "bike_key", "ts": T0, "bike": "ghost1", "station": "B", "lat": POS["B"][0],
                 "lon": POS["B"][1], "vtype": "196", "zone": "mannheim", "disabled": False,
                 "reserved": False, "since_ts": T0})

    def dep(ts, bike, sid, batch=1, prev_ts=None):
        la, lo = POS[sid]
        rows.append({"type": "dep", "ts": ts, "prev_ts": prev_ts or ts - 60, "bike": bike, "station": sid,
                     "lat": la, "lon": lo, "vtype": "196", "zone": "ludwigshafen" if sid == "L" else "mannheim",
                     "batch": batch, "since_ts": T0})

    def arr(ts, bike, sid, batch=1):
        la, lo = POS[sid]
        rows.append({"type": "arr", "ts": ts, "bike": bike, "station": sid, "lat": la, "lon": lo,
                     "vtype": "196", "zone": "ludwigshafen" if sid == "L" else "mannheim", "batch": batch})

    # Night van: 6 bikes vanish from A in one poll at 03:00 local (off-peak).
    for i in range(6):
        dep(T0 + 3600, f"van{i}", "A", batch=6)
    # Rider wave at the university, 07:55 local (weekday peak): 6 drop-offs in one poll.
    for i in range(6):
        dep(T0 + 5 * 3600 + 55 * 60 - 600 - 60 * i, f"r{i}", "A")
        arr(T0 + 5 * 3600 + 55 * 60, f"w{i}", "B", batch=6)
    # A cross-Rhine ride A -> L at 08:20 local, 12 minutes.
    dep(T0 + 6 * 3600 + 20 * 60, "x1", "A")
    arr(T0 + 6 * 3600 + 32 * 60, "x2", "L")
    # Pickups released after the 05:00-06:00 hole: in_gap.
    dep(T0 + 240 * 60, "g1", "A", prev_ts=T0 + 179 * 60)
    return rows


def write(folder: Path, rows, name="010000Z_1.jsonl.gz"):
    day = folder / "2026" / "12" / "07"
    day.mkdir(parents=True, exist_ok=True)
    with gzip.open(day / name, "wt") as fh:
        for r in rows:
            fh.write(json.dumps({k: v for k, v in r.items() if v is not None}) + "\n")


@pytest.fixture()
def con(tmp_path):
    write(tmp_path / "data", build_rows())
    c = duckdb.connect(":memory:")
    cov = ingest.run(c, tmp_path / "data")
    trips.run(c)
    supply_demand.run(c)
    yield c, cov
    c.close()


def test_coverage_counts_the_hole_as_unobserved(con):
    con, cov = con
    assert cov.span_h == 7.0
    assert 5.9 <= cov.observed_h <= 6.1            # 7 h minus the 1 h hole
    assert any(g["gap_s"] == 3660 for g in cov.gaps)


def test_duplicate_files_are_deduplicated(tmp_path):
    rows = build_rows()
    write(tmp_path / "data", rows, "a.jsonl.gz")
    write(tmp_path / "data", rows, "b.jsonl.gz")     # same batch delivered twice
    c = duckdb.connect(":memory:")
    cov = ingest.run(c, tmp_path / "data")
    assert cov.duplicates_dropped == len(rows)
    assert c.execute("SELECT count(*) FROM station_events WHERE kind = 'dep'").fetchone()[0] == 14


def test_starvation_and_saturation(con):
    con, _ = con
    r = con.execute("SELECT station, starvation_all, saturation FROM station_rates ORDER BY station").fetchall()
    rates = {s: (st, sat) for s, st, sat in r}
    assert rates["A"][0] == pytest.approx(1 / 6, abs=0.01)   # 1 h empty of 6 h observed
    assert rates["L"][1] == pytest.approx(1.0)               # full all the time
    assert rates["B"][1] is None                             # no capacity -> undefined


def test_van_rules(con):
    con, _ = con
    v = dict(con.execute("""SELECT bike, is_van FROM station_events""").fetchall())
    assert all(v[f"van{i}"] for i in range(6))               # off-peak batch of 6
    assert not any(v[f"w{i}"] for i in range(6))             # peak rider wave is NOT a van
    assert v["g1"] is False                                  # gap events are never vans
    assert con.execute("SELECT in_gap FROM station_events WHERE bike = 'g1'").fetchone()[0]


def test_trip_classes_and_rider_filter(con):
    con, _ = con
    t = con.execute("""SELECT trip_class FROM trips WHERE start_bike = 'x1' AND end_bike = 'x2'""").fetchall()
    assert t == [("mannheim_ludwigshafen",)]
    # the six rider arrivals pair with the six rider pickups and stay rider trips
    n = con.execute("SELECT count(*) FROM trips WHERE end_bike LIKE 'w%' AND is_rider_trip").fetchone()[0]
    assert n == 6


def test_kaplan_meier():
    km = fleet.kaplan_meier(np.array([1.0, 2.0, 3.0, 4.0]), np.array([1, 1, 0, 1]))
    # S(1)=3/4, S(2)=3/4*2/3=1/2, censored at 3, S(4)=1/2*0=0
    assert list(km.survival.round(3)) == [1.0, 0.75, 0.5, 0.0]
    assert fleet.km_quantile(km, 0.5) == 2.0


def test_ghost_audit_waits_for_48h(con):
    con, cov = con
    res = fleet.run(con, cov.span_h)
    assert res["ghost_ready"] is False
    assert not res["ghost_audit"].qualifies_ghost.any()


def test_full_pipeline_writes_report(tmp_path):
    write(tmp_path / "data", build_rows())
    out = tmp_path / "out"
    rc = run.main(["--data", str(tmp_path / "data"), "--db", ":memory:", "--out", str(out),
                   "--cache-dir", str(tmp_path / "cache"), "--offline"])
    assert rc == 0
    text = (out / "report.md").read_text()
    assert "NOT YET" in text and "Ghost-bike rule: NOT YET" in text
    assert (out / "map.html").exists() and (out / "charts.html").exists()
    assert (out / "tables" / "station_rates.csv").exists()


def test_expansion_baseline_runs(tmp_path):
    from analysis.offer_demand import expansion

    write(tmp_path / "data", build_rows())
    db = str(tmp_path / "nb.duckdb")
    assert run.main(["--data", str(tmp_path / "data"), "--db", db, "--out", str(tmp_path / "out"),
                     "--cache-dir", str(tmp_path / "cache"), "--offline", "--no-map"]) == 0
    out = tmp_path / "exp"
    assert expansion.main(["--db", db, "--out", str(out)]) == 0
    kpis = json.loads((out / "baseline_kpis.json").read_text())
    assert {s["station"] for s in kpis["stations"]} == {"A", "B"}      # Mannheim only
    assert (out / "cells.geojson").exists()
