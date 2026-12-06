#!/usr/bin/env python3
"""
build_duckdb.py — load every collected batch (data/**/*.jsonl.gz) into DuckDB,
pair departures/arrivals into inferred trips, and print a summary or run SQL.

    # get the data (once), then refresh with `git -C ../nextbike-data pull`
    git clone --branch data --single-branch https://github.com/<you>/<repo>.git ../nextbike-data

    python analysis/build_duckdb.py --data ../nextbike-data/data            # build + summary
    python analysis/build_duckdb.py --data ../nextbike-data/data --since 2026-12-01
    python analysis/build_duckdb.py --sql "SELECT * FROM stockouts ORDER BY duration_s DESC LIMIT 20"
    duckdb nextbike.duckdb                                                   # or explore in the CLI

Tables / views created (times: *_ts = epoch s UTC, *_local = Europe/Berlin):
  events                   every raw row (the source of truth; see poll_batch.py)
  polls                    one row per snapshot; gap_s shows collection gaps
  coverage_hourly          polls per hour, max gap; check this before trusting rates
  stations                 latest metadata per station
  station_status           station_key + station change rows (bikes, docks, ...)
  stockouts                closed 0-bike spells (+ censoring flags, max_gap_s)
  stockouts_open           stations whose latest status is 0 bikes
  departures, arrivals, moves
  inferred_trips           paired trips (match_method, match_confidence, rebalance flags)
  station_hourly           departures / arrivals / net per station and local hour
  station_daily            per station and day: departures, arrivals, minutes empty,
                           time-weighted mean bikes available
  fleet_daily              study-area bikes, trips, trips per bike per day
  idle_bikes               bikes parked at one spot > 48 h at the latest keyframe
"""

from __future__ import annotations

import argparse
import sys
import time
from bisect import insort
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent

# Trip pairing parameters (same logic as ingestion/poller.py)
DRIFT_M = 50
MIN_TRIP_S = 60
MAX_TRIP_S = 3 * 3600
MAX_SPEED_KMH = 25.0
TYPICAL_SPEED_KMH = 12.0
ROUND_TRIP_MAX_S = 15 * 60
REBALANCE_BATCH_MIN = 3

COLUMNS = {
    "type": "VARCHAR", "ts": "BIGINT", "prev_ts": "BIGINT", "run": "VARCHAR",
    "duration_s": "BIGINT", "resumed_from": "BIGINT", "fetched_at": "BIGINT",
    "gap_s": "BIGINT", "baseline": "BOOLEAN", "feed_bikes": "INTEGER",
    "study_bikes": "INTEGER", "dep": "INTEGER", "arr": "INTEGER", "gbfs": "VARCHAR",
    "station": "VARCHAR", "name": "VARCHAR", "lat": "DOUBLE", "lon": "DOUBLE",
    "region": "VARCHAR", "zone": "VARCHAR", "capacity": "INTEGER", "virtual": "BOOLEAN",
    "bikes": "INTEGER", "docks": "INTEGER", "renting": "BOOLEAN", "installed": "BOOLEAN",
    "returning": "BOOLEAN", "start_ts": "BIGINT", "end_ts": "BIGINT",
    "left_censored": "BOOLEAN", "right_censored": "BOOLEAN", "max_gap_s": "BIGINT",
    "bike": "VARCHAR", "vtype": "VARCHAR", "disabled": "BOOLEAN", "reserved": "BOOLEAN",
    "since_ts": "BIGINT", "batch": "INTEGER", "from_station": "VARCHAR",
    "from_lat": "DOUBLE", "from_lon": "DOUBLE", "from_zone": "VARCHAR", "dist_m": "DOUBLE",
}

VIEWS = """
CREATE OR REPLACE MACRO local_ts(t) AS (to_timestamp(t) AT TIME ZONE 'Europe/Berlin');
CREATE OR REPLACE MACRO hav_m(lat1, lon1, lat2, lon2) AS
    2 * 6371008.8 * asin(sqrt(pow(sin(radians(lat2 - lat1) / 2), 2)
        + cos(radians(lat1)) * cos(radians(lat2)) * pow(sin(radians(lon2 - lon1) / 2), 2)));

CREATE OR REPLACE VIEW polls AS
    SELECT ts, local_ts(ts) AS t_local, gap_s, baseline, feed_bikes, study_bikes, dep, arr, gbfs, src
    FROM events WHERE type = 'poll';

CREATE OR REPLACE VIEW coverage_hourly AS
    SELECT date_trunc('hour', local_ts(ts)) AS hour_local, count(*) AS polls,
           max(gap_s) AS max_gap_s, round(count(*) / 60.0, 2) AS coverage
    FROM events WHERE type = 'poll' GROUP BY 1 ORDER BY 1;

CREATE OR REPLACE VIEW stations AS
    SELECT station, arg_max(name, ts) AS name, arg_max(lat, ts) AS lat, arg_max(lon, ts) AS lon,
           arg_max(region, ts) AS region, arg_max(zone, ts) AS zone,
           arg_max(capacity, ts) AS capacity, arg_max(virtual, ts) AS virtual
    FROM events WHERE type = 'station_meta' GROUP BY station;

CREATE OR REPLACE VIEW station_status AS
    SELECT ts, local_ts(ts) AS t_local, station, zone, bikes, docks, renting, installed, "returning",
           type = 'station_key' AS is_keyframe
    FROM events WHERE type IN ('station_key', 'station');

CREATE OR REPLACE VIEW stockouts AS
    SELECT e.station, s.name, e.zone, e.start_ts, e.end_ts, local_ts(e.start_ts) AS start_local,
           e.duration_s, e.left_censored, e.right_censored, e.max_gap_s
    FROM events e LEFT JOIN stations s USING (station) WHERE e.type = 'stockout';

CREATE OR REPLACE VIEW stockouts_open AS
    WITH last AS (
        SELECT station, arg_max(bikes, ts) AS bikes, arg_max(renting, ts) AS renting,
               arg_max(installed, ts) AS installed, max(ts) AS ts
        FROM station_status GROUP BY station)
    SELECT l.station, s.name, s.zone, local_ts(l.ts) AS as_of_local
    FROM last l LEFT JOIN stations s USING (station)
    WHERE l.bikes = 0 AND l.renting AND l.installed;

CREATE OR REPLACE VIEW departures AS
    SELECT ts, prev_ts, local_ts(ts) AS t_local, bike, station, lat, lon, vtype, zone, batch, since_ts
    FROM events WHERE type = 'dep';
CREATE OR REPLACE VIEW arrivals AS
    SELECT ts, local_ts(ts) AS t_local, bike, station, lat, lon, vtype, zone, batch
    FROM events WHERE type = 'arr';
CREATE OR REPLACE VIEW moves AS
    SELECT ts, prev_ts, type, bike, from_station, from_zone, station, zone, dist_m, vtype
    FROM events WHERE type IN ('mov', 'snap', 'enter', 'leave');

CREATE OR REPLACE VIEW station_hourly AS
    WITH d AS (SELECT station, date_trunc('hour', t_local) AS hour_local, count(*) AS departures
               FROM departures WHERE station IS NOT NULL AND batch < 3 GROUP BY ALL),
         a AS (SELECT station, date_trunc('hour', t_local) AS hour_local, count(*) AS arrivals
               FROM arrivals WHERE station IS NOT NULL AND batch < 3 GROUP BY ALL)
    SELECT station, s.name, s.zone, hour_local, coalesce(departures, 0) AS departures,
           coalesce(arrivals, 0) AS arrivals,
           coalesce(arrivals, 0) - coalesce(departures, 0) AS net
    FROM d FULL JOIN a USING (station, hour_local) LEFT JOIN stations s USING (station);

-- Time-weighted bikes available: station state is forward-filled onto every
-- poll (ASOF join), each poll weighted by the time to the next poll, capped at
-- 120 s so collection gaps between runs are not attributed to any value.
CREATE OR REPLACE VIEW station_daily AS
    WITH p AS (
        SELECT ts, least(coalesce(lead(ts) OVER (ORDER BY ts), ts + 60) - ts, 120) AS dt
        FROM events WHERE type = 'poll'),
    grid AS (
        SELECT st.station, p.ts, p.dt
        FROM (SELECT DISTINCT station FROM station_status) st CROSS JOIN p),
    filled AS (
        SELECT g.station, g.ts, g.dt, s.bikes, s.renting, s.installed
        FROM grid g ASOF LEFT JOIN station_status s ON g.station = s.station AND g.ts >= s.ts),
    avail AS (
        SELECT station, CAST(local_ts(ts) AS DATE) AS day,
               sum(bikes * dt) / nullif(sum(dt) FILTER (WHERE bikes IS NOT NULL), 0) AS mean_bikes,
               sum(dt) FILTER (WHERE bikes = 0 AND renting AND installed) / 60.0 AS minutes_empty,
               sum(dt) FILTER (WHERE bikes IS NOT NULL) / 60.0 AS minutes_observed
        FROM filled GROUP BY ALL),
    flows AS (
        SELECT station, CAST(hour_local AS DATE) AS day,
               sum(departures) AS departures, sum(arrivals) AS arrivals
        FROM station_hourly GROUP BY ALL)
    SELECT a.station, s.name, s.zone, a.day, round(a.mean_bikes, 2) AS mean_bikes,
           round(coalesce(a.minutes_empty, 0)) AS minutes_empty, round(a.minutes_observed) AS minutes_observed,
           coalesce(f.departures, 0) AS departures, coalesce(f.arrivals, 0) AS arrivals
    FROM avail a LEFT JOIN flows f USING (station, day) LEFT JOIN stations s USING (station);

CREATE OR REPLACE VIEW idle_bikes AS
    WITH k AS (SELECT * FROM events WHERE type = 'bike_key'
               QUALIFY ts = max(ts) OVER ()),
         later AS (SELECT DISTINCT bike FROM events
                   WHERE type IN ('dep', 'mov', 'snap', 'leave') AND ts > (SELECT max(ts) FROM k))
    SELECT k.bike, k.station, s.name, k.zone, k.vtype, k.disabled,
           round((k.ts - k.since_ts) / 3600.0, 1) AS parked_hours_at_keyframe
    FROM k LEFT JOIN stations s USING (station)
    WHERE k.ts - k.since_ts > 48 * 3600 AND k.bike NOT IN (SELECT bike FROM later)
    ORDER BY parked_hours_at_keyframe DESC;
"""

FLEET_VIEW = """
CREATE OR REPLACE VIEW fleet_daily AS
    WITH b AS (SELECT CAST(local_ts(ts) AS DATE) AS day, avg(study_bikes) AS bikes, count(*) AS polls
               FROM polls GROUP BY 1),
         t AS (SELECT CAST(local_ts(start_ts) AS DATE) AS day,
                      count(*) FILTER (WHERE status = 'closed' AND NOT rebalance_suspect) AS trips,
                      count(*) FILTER (WHERE status = 'closed' AND rebalance_suspect) AS rebalance_moves,
                      count(*) FILTER (WHERE start_ts IS NOT NULL) AS departures
               FROM inferred_trips GROUP BY 1)
    SELECT b.day, b.polls, round(b.bikes) AS study_bikes, t.departures, t.trips,
           t.rebalance_moves, round(t.trips / nullif(b.bikes, 0), 2) AS trips_per_bike
    FROM b LEFT JOIN t USING (day) ORDER BY day;
"""


def load(con: duckdb.DuckDBPyConnection, data: Path, since: str | None) -> int:
    files = sorted(data.glob("**/*.jsonl.gz"))
    if since:
        cut = since.replace("-", "/")
        files = [f for f in files if "/".join(f.relative_to(data).parts[:3]) >= cut]
    if not files:
        sys.exit(f"No *.jsonl.gz files under {data}")
    cols = "{" + ", ".join(f"'{k}': '{v}'" for k, v in COLUMNS.items()) + "}"
    con.execute("DROP TABLE IF EXISTS events")
    con.execute(f"""
        CREATE TABLE events AS
        SELECT * EXCLUDE (filename), filename AS src
        FROM read_json(?, format = 'newline_delimited', columns = {cols},
                       filename = true, compression = 'gzip')
    """, [[str(f) for f in files]])
    return len(files)


def pair_trips(con: duckdb.DuckDBPyConnection) -> None:
    """Greedy pairing of departures with arrivals (bike_id is rotated per rental).

    For every arrival, in time order: an exact same-id departure wins; else
    pick the open departure of the same vehicle type whose implied straight-line
    speed is plausible (<= 25 km/h) and closest to 12 km/h. A same-spot return
    within 15 min counts as speed 0 (round trip / cancelled rental).
    match_confidence = 1 / number of candidates. Departures not matched within
    3 h become 'departure_only'; unmatched arrivals 'arrival_only'.
    """
    import math

    def hav(a1, o1, a2, o2):
        p1, p2 = math.radians(a1), math.radians(a2)
        h = (math.sin((p2 - p1) / 2) ** 2
             + math.cos(p1) * math.cos(p2) * math.sin(math.radians(o2 - o1) / 2) ** 2)
        return 2 * 6371008.8 * math.asin(math.sqrt(h))

    deps = con.execute("""SELECT ts, prev_ts, bike, station, lat, lon, vtype, zone, batch
                          FROM events WHERE type='dep' ORDER BY ts""").fetchall()
    arrs = con.execute("""SELECT ts, bike, station, lat, lon, vtype, zone, batch
                          FROM events WHERE type='arr' ORDER BY ts""").fetchall()

    out = []
    open_by_vt: dict[str, list] = {}   # vtype -> sorted [(prev_ts, idx)]
    by_bike: dict[str, int] = {}
    used = [False] * len(deps)
    di = 0

    def close(d, a, method, conf, n):
        dist = hav(d[4], d[5], a[3], a[4])
        dur = a[0] - d[1]
        spd = dist / dur * 3.6 if dur > 0 else None
        reasons = []
        if (d[8] or 1) >= REBALANCE_BATCH_MIN:
            reasons.append(f"batch_departure:{d[8]}")
        if (a[7] or 1) >= REBALANCE_BATCH_MIN:
            reasons.append(f"batch_arrival:{a[7]}")
        if spd and spd > MAX_SPEED_KMH:
            reasons.append("high_speed")
        out.append(("closed", method, conf, n, d[6], d[2], d[1], d[3], d[4], d[5], d[7],
                    a[1], a[0], a[2], a[3], a[4], a[6], round(dist, 1), dur,
                    round(spd, 2) if spd is not None else None, d[7] != a[6], dist < DRIFT_M,
                    bool(reasons), ",".join(reasons) or None))

    for a in arrs:
        a_ts, a_bike, _, a_lat, a_lon, a_vt, _, _ = a
        while di < len(deps) and deps[di][0] <= a_ts:
            d = deps[di]
            insort(open_by_vt.setdefault(d[6], []), (d[1], di))
            by_bike[d[2]] = di
            di += 1
        j = by_bike.get(a_bike)
        if j is not None and not used[j]:
            used[j] = True
            close(deps[j], a, "same_id", 1.0, 1)
            continue
        lst = open_by_vt.get(a_vt, [])
        # drop departures too old to still be riding
        while lst and (used[lst[0][1]] or a_ts - lst[0][0] > MAX_TRIP_S):
            lst.pop(0)
        best, best_score, n = None, None, 0
        for prev_ts, j in lst:
            if used[j]:
                continue
            dur = a_ts - prev_ts
            if dur < MIN_TRIP_S:
                continue
            d = deps[j]
            dist = hav(d[4], d[5], a_lat, a_lon)
            if dist < DRIFT_M:
                if dur > ROUND_TRIP_MAX_S:
                    continue
                score = TYPICAL_SPEED_KMH
            else:
                spd = dist / dur * 3.6
                if spd > MAX_SPEED_KMH:
                    continue
                score = abs(spd - TYPICAL_SPEED_KMH)
            n += 1
            if best_score is None or score < best_score:
                best, best_score = j, score
        if best is None:
            out.append(("arrival_only", None, None, 0, a_vt, None, None, None, None, None, None,
                        a_bike, a_ts, a[2], a_lat, a_lon, a[6], None, None, None, None, None,
                        (a[7] or 1) >= REBALANCE_BATCH_MIN, None))
        else:
            used[best] = True
            close(deps[best], a, "id_rotation", round(1 / n, 3), n)

    for j, d in enumerate(deps):
        if not used[j]:
            out.append(("departure_only", None, None, 0, d[6], d[2], d[1], d[3], d[4], d[5], d[7],
                        None, None, None, None, None, None, None, None, None, None, None,
                        (d[8] or 1) >= REBALANCE_BATCH_MIN, None))

    con.execute("""CREATE OR REPLACE TABLE inferred_trips (
        status VARCHAR, match_method VARCHAR, match_confidence DOUBLE, n_candidates INTEGER,
        vtype VARCHAR, start_bike VARCHAR, start_ts BIGINT, start_station VARCHAR,
        start_lat DOUBLE, start_lon DOUBLE, start_zone VARCHAR, end_bike VARCHAR, end_ts BIGINT,
        end_station VARCHAR, end_lat DOUBLE, end_lon DOUBLE, end_zone VARCHAR, distance_m DOUBLE,
        duration_s BIGINT, speed_kmh DOUBLE, is_cross_border BOOLEAN, is_round_trip BOOLEAN,
        rebalance_suspect BOOLEAN, rebalance_reason VARCHAR)""")
    if out:
        con.executemany("INSERT INTO inferred_trips VALUES (" + ",".join("?" * 24) + ")", out)


def summary(con: duckdb.DuckDBPyConnection) -> None:
    def show(title, sql):
        print(f"\n== {title}")
        con.sql(sql).show(max_width=160)

    show("Collection coverage", """
        SELECT count(*) AS polls, min(t_local) AS first, max(t_local) AS last,
               round(count(*) / ((max(ts) - min(ts)) / 60.0 + 1), 3) AS coverage,
               max(gap_s) AS max_gap_s, sum(baseline::INT) AS baselines
        FROM polls""")
    show("Trips by status / method", """
        SELECT status, match_method, count(*) AS n, round(avg(match_confidence), 2) AS avg_conf,
               sum(rebalance_suspect::INT) AS rebalance_flagged,
               round(median(duration_s) / 60, 1) AS median_min, round(median(distance_m)) AS median_m
        FROM inferred_trips GROUP BY ALL ORDER BY n DESC""")
    show("Cross-border flows (closed, not rebalancing)", """
        SELECT start_zone, end_zone, count(*) AS trips FROM inferred_trips
        WHERE status = 'closed' AND NOT rebalance_suspect AND is_cross_border
        GROUP BY ALL ORDER BY trips DESC""")
    show("Mannheim stations: most minutes empty", """
        SELECT name, sum(minutes_empty) AS minutes_empty, sum(minutes_observed) AS observed,
               round(100 * sum(minutes_empty) / nullif(sum(minutes_observed), 0), 1) AS pct_empty,
               sum(departures) AS departures
        FROM station_daily WHERE zone = 'mannheim'
        GROUP BY name ORDER BY minutes_empty DESC LIMIT 10""")
    show("Mannheim stations empty right now", "SELECT * FROM stockouts_open WHERE zone = 'mannheim'")
    show("Fleet per day", "SELECT * FROM fleet_daily")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Build a DuckDB database from collected batches")
    ap.add_argument("--data", type=Path, default=ROOT / "data",
                    help="folder containing YYYY/MM/DD/*.jsonl.gz (a checkout of the data branch)")
    ap.add_argument("--db", default=str(ROOT / "nextbike.duckdb"), help="DuckDB file (':memory:' ok)")
    ap.add_argument("--since", help="only load days >= YYYY-MM-DD")
    ap.add_argument("--sql", help="run this query after building and print the result")
    ap.add_argument("--no-build", action="store_true", help="query the existing DB without reloading")
    args = ap.parse_args(argv)

    con = duckdb.connect(args.db)
    if not args.no_build:
        t0 = time.time()
        n = load(con, args.data, args.since)
        con.execute(VIEWS)
        pair_trips(con)
        con.execute(FLEET_VIEW)
        rows = con.execute("SELECT count(*) FROM events").fetchall()[0][0]
        print(f"Loaded {rows:,} rows from {n} files into {args.db} in {time.time() - t0:.1f}s")
    if args.sql:
        con.sql(args.sql).show(max_width=200, max_rows=200)
    elif not args.no_build:
        summary(con)
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
