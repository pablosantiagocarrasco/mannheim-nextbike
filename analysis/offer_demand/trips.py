"""Stage 2: trip reconstruction, jitter filter, van-rebalancing tags, OD classes.

The hard fact behind this stage: nextbike_vn (GBFS 2.3) gives a bike a NEW
bike_id after every rental. So a trip can never be followed by id. What we
do know exactly is that an id vanished from station A at time t0 (a pickup)
and a new id appeared at station B at time t1 (a drop-off). Pairing the two
is a matching problem, solved greedily in build_duckdb.pair_trips (same
vehicle type, plausible straight-line speed, closest to a typical 12 km/h).
Every trip keeps `match_confidence` = 1 / candidates. Consequences:

* station departure and arrival counts: exact, used for stages 3 and 4;
* trip durations and distances: plausible in aggregate, not per trip;
* origin-destination pairs and cross-border shares: heuristic. The report
  shows them next to the high-confidence subset so you can see how much
  they move.

Rebalancing is tagged on two levels:

* events (`station_events.is_van`): outside peak hours, a pickup or
  drop-off together with >= VAN_BATCH_ANYTIME others of the same kind
  within VAN_CLUSTER_WINDOW_S and VAN_CLUSTER_RADIUS_M (>= VAN_BATCH_OFFPEAK
  at night). In peak hours rider waves look the same (students arriving
  before an 08:00 lecture), so only >= VAN_BATCH_PEAK bikes in a single
  poll at one station count as a van there. Rider flows in stage 3 exclude
  van events. Known ambiguity: a late train emptying at the Hauptbahnhof
  also produces a burst of pickups; a real van pickup should reappear as a
  drop-off batch elsewhere, so the report compares the two counts.
* trips (`trips.is_rebalance`): either end is a van event, or the implied
  straight-line speed is above MAX_RIDER_SPEED_KMH.

Collection gaps: when the collector was blind for longer than
MAX_POLL_WEIGHT_S, every rental in between shows up at once in the first
snapshot afterwards. Those events and any trip touching them are tagged
`in_gap`; they count in totals but not in timing or trip statistics.

GPS jitter: the collector already debounces moves of docked bikes (a move
must hold for 2 polls, 50-150 m snaps are separate). What can remain is a
pickup and drop-off at the same spot within two minutes (a cancelled rental
or an id glitch); those are tagged `is_jitter` and dropped from rider trips.
"""

from __future__ import annotations

import duckdb
import pandas as pd

from analysis import build_duckdb as bd
from analysis.offer_demand import config as C
from analysis.offer_demand.ingest import peak_case


def tag_van_events(con: duckdb.DuckDBPyConnection) -> None:
    """Fill station_events.cluster_n / is_van / van_reason (rules in config)."""
    r, w = C.VAN_CLUSTER_RADIUS_M, C.VAN_CLUSTER_WINDOW_S
    any_n, off_n, peak_n = C.VAN_BATCH_ANYTIME, C.VAN_BATCH_OFFPEAK, C.VAN_BATCH_PEAK
    off = "(" + ",".join(str(h) for h in sorted(C.OFFPEAK_HOURS)) + ")"
    con.execute(f"""
        CREATE OR REPLACE TABLE station_events AS
        WITH c AS (
            SELECT a.eid, count(*) AS cluster_n
            FROM station_events a JOIN station_events b
              ON a.kind = b.kind AND abs(a.ts - b.ts) <= {w}
             AND NOT b.in_gap
             AND hav_m(a.lat, a.lon, b.lat, b.lon) <= {r}
            GROUP BY a.eid),
        e AS (SELECT s.* EXCLUDE (cluster_n, is_van, van_reason), coalesce(c.cluster_n, 0) AS cluster_n,
                     {peak_case('s.hour', 's.day_type')} AS is_peak
              FROM station_events s LEFT JOIN c USING (eid))   -- gap events have no cluster row
        SELECT * EXCLUDE (is_peak),
               -- Events released together after a collection gap cluster by
               -- construction, so they are never called a van.
               CASE WHEN in_gap THEN NULL
                    WHEN is_peak AND station_batch >= {peak_n} THEN 'peak_batch>={peak_n}'
                    WHEN is_peak THEN NULL
                    WHEN cluster_n >= {any_n} THEN 'batch>={any_n}'
                    WHEN cluster_n >= {off_n} AND hour IN {off} THEN 'night_batch>={off_n}'
               END AS van_reason
        FROM e
    """)
    con.execute("""
        CREATE OR REPLACE TABLE station_events AS
        SELECT * EXCLUDE (van_reason), van_reason IS NOT NULL AS is_van, van_reason
        FROM station_events
    """)


def trip_class_case(a: str = "start_zone", b: str = "end_zone") -> str:
    h = C.HOME_ZONE
    return f"""CASE
        WHEN {a} IS NULL OR {b} IS NULL THEN NULL
        WHEN {a} = '{h}' AND {b} = '{h}' THEN 'intra_mannheim'
        WHEN '{h}' IN ({a}, {b}) AND 'ludwigshafen' IN ({a}, {b}) THEN 'mannheim_ludwigshafen'
        WHEN '{h}' IN ({a}, {b}) THEN 'mannheim_heidelberg_vrn'
        ELSE 'outside_mannheim' END"""


def build_trips(con: duckdb.DuckDBPyConnection) -> None:
    bd.pair_trips(con)          # -> inferred_trips (heuristic pairing, see module docstring)
    con.execute(bd.FLEET_VIEW)  # keep build_duckdb's own fleet_daily view working
    con.execute(f"""
        CREATE OR REPLACE TABLE trips AS
        WITH t AS (
            SELECT i.*, vclass_of(i.vtype) AS vclass,
                   coalesce(d.in_gap, FALSE) OR coalesce(a.in_gap, FALSE) AS in_gap,
                   d.is_van AS dep_van, d.van_reason AS dep_reason,
                   a.is_van AS arr_van, a.van_reason AS arr_reason,
                   local_ts(coalesce(i.start_ts, i.end_ts)) AS t_local
            FROM inferred_trips i
            -- a hashed id has exactly one departure and one arrival (ids rotate per rental);
            -- note inferred_trips.start_ts is the last poll the bike was SEEN, not the dep row's ts
            LEFT JOIN station_events d
                   ON d.kind = 'dep' AND d.bike = i.start_bike AND d.prev_ts = i.start_ts
            LEFT JOIN station_events a
                   ON a.kind = 'arr' AND a.bike = i.end_bike AND a.ts = i.end_ts)
        SELECT *,
            (status = 'closed' AND distance_m < {C.JITTER_MAX_M} AND duration_s < {C.JITTER_MAX_S})
                AS is_jitter,
            concat_ws(',',
                CASE WHEN dep_van THEN 'pickup:' || dep_reason END,
                CASE WHEN arr_van THEN 'dropoff:' || arr_reason END,
                CASE WHEN speed_kmh > {C.MAX_RIDER_SPEED_KMH} THEN 'speed>{C.MAX_RIDER_SPEED_KMH}kmh' END
            ) AS van_reasons,
            {trip_class_case()} AS trip_class,
            hour(t_local) AS hour, CAST(t_local AS DATE) AS day
        FROM t
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE trips AS
        SELECT *, van_reasons <> '' AS is_rebalance,
               status = 'closed' AND NOT is_jitter AND van_reasons = '' AND NOT in_gap AS is_rider_trip
        FROM trips
    """)


def summary(con: duckdb.DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    out = {}
    out["status"] = con.execute("""
        SELECT status, count(*) AS n,
               count(*) FILTER (WHERE is_jitter) AS jitter,
               count(*) FILTER (WHERE in_gap) AS spans_collection_gap,
               count(*) FILTER (WHERE is_rebalance) AS rebalance,
               count(*) FILTER (WHERE is_rider_trip) AS rider_trips,
               round(avg(match_confidence), 2) AS avg_match_confidence
        FROM trips GROUP BY 1 ORDER BY n DESC""").df()
    out["events"] = con.execute("""
        SELECT kind, vclass, count(*) AS events, count(*) FILTER (WHERE is_van) AS van_tagged,
               round(100.0 * count(*) FILTER (WHERE is_van) / count(*), 1) AS van_pct
        FROM station_events GROUP BY ALL ORDER BY kind, vclass""").df()
    out["van_reasons"] = con.execute("""
        SELECT van_reasons, count(*) AS trips FROM trips
        WHERE is_rebalance GROUP BY 1 ORDER BY 2 DESC""").df()
    # Trip classes for all rider trips and for the high-confidence subset only.
    out["classes"] = con.execute("""
        SELECT trip_class, vclass,
               count(*) AS rider_trips,
               count(*) FILTER (WHERE match_confidence >= 0.5) AS high_conf_trips,
               round(median(duration_s) / 60.0, 1) AS median_min,
               round(median(distance_m)) AS median_straight_m
        FROM trips WHERE is_rider_trip GROUP BY ALL ORDER BY rider_trips DESC""").df()
    tot = out["classes"].groupby("trip_class")[["rider_trips", "high_conf_trips"]].sum()
    shares = (tot / tot.sum() * 100).round(1).add_suffix("_pct")
    out["class_shares"] = tot.join(shares).reset_index().sort_values("rider_trips", ascending=False)
    out["confidence"] = con.execute("""
        SELECT CASE WHEN match_confidence >= 1 THEN '1 (unique)'
                    WHEN match_confidence >= 0.5 THEN '0.5-1'
                    WHEN match_confidence >= 0.2 THEN '0.2-0.5'
                    ELSE '<0.2' END AS confidence_band,
               count(*) AS rider_trips
        FROM trips WHERE is_rider_trip GROUP BY 1 ORDER BY 1""").df()
    return out


def od_pairs(con: duckdb.DuckDBPyConnection, min_trips: int = 2) -> pd.DataFrame:
    """Station-to-station rider flows for desire lines (heuristic, see docstring)."""
    return con.execute(f"""
        SELECT start_station, end_station, any_value(trip_class) AS trip_class,
               avg(start_lat) AS start_lat, avg(start_lon) AS start_lon,
               avg(end_lat) AS end_lat, avg(end_lon) AS end_lon,
               count(*) AS trips, round(sum(match_confidence), 2) AS weighted_trips
        FROM trips
        WHERE is_rider_trip AND start_station IS NOT NULL AND end_station IS NOT NULL
          AND start_station <> end_station
          AND ('{C.HOME_ZONE}' IN (start_zone, end_zone))
        GROUP BY start_station, end_station
        HAVING count(*) >= {min_trips}
        ORDER BY trips DESC""").df()


def run(con: duckdb.DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    tag_van_events(con)
    build_trips(con)
    return summary(con)
