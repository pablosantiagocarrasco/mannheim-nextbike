"""Stage 1: ingestion and cleaning (DuckDB).

What the collector actually writes (collector/poll_batch.py) is not three raw
GBFS files per minute but one event stream per ~14-minute batch:
station keyframes + changes, closed stockout spells, and bike events
(dep / arr / mov / snap / enter / leave / flag) with a daily bike keyframe.
analysis/build_duckdb.py already loads that stream; this module builds on it:

  1. load every data/YYYY/MM/DD/*.jsonl.gz with DuckDB's read_json
     (build_duckdb.load) and drop exact duplicate events, which appear if two
     batches ever overlap (for example after a lost Actions cache);
  2. build `poll_grid`: one row per distinct feed snapshot (`last_updated`),
     each weighted by the time to the next snapshot, capped at
     MAX_POLL_WEIGHT_S so the hand-off gaps between batches and longer
     outages count as "not observed" instead of being forward-filled;
  3. build `station_hour`: per station and local clock hour, how many seconds
     we observed it active, empty (0 bikes) and full (bikes >= capacity);
  4. attach vehicle classes (standard vs cargo) from config.VEHICLE_TYPES;
  5. summarise coverage, which every later stage uses to say whether its
     result is meaningful yet.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pandas as pd

from analysis import build_duckdb as bd
from analysis.offer_demand import config as C


def _hour_set_sql(hours: set[int]) -> str:
    return "(" + ",".join(str(h) for h in sorted(hours)) + ")"


def band_case(col: str = "hour") -> str:
    """SQL CASE mapping a local hour to its band label (config.BANDS)."""
    parts = []
    for label, a, b in C.BANDS:
        cond = f"{col} >= {a} AND {col} < {b}" if a < b else f"({col} >= {a} OR {col} < {b})"
        parts.append(f"WHEN {cond} THEN '{label}'")
    return "CASE " + " ".join(parts) + " END"


def day_type_case(day_col: str = "day") -> str:
    hol = ",".join(f"DATE '{d}'" for d in sorted(C.HOLIDAYS))
    return (f"CASE WHEN isodow({day_col}) IN (6, 7) OR {day_col} IN ({hol}) "
            f"THEN 'weekend' ELSE 'weekday' END")


def peak_case(hour_col: str = "hour", dt_col: str = "day_type") -> str:
    return (f"(({dt_col} = 'weekday' AND {hour_col} IN {_hour_set_sql(C.PEAK_HOURS_WEEKDAY)}) OR "
            f"({dt_col} = 'weekend' AND {hour_col} IN {_hour_set_sql(C.PEAK_HOURS_WEEKEND)}))")


@dataclass
class Coverage:
    files: int
    events: int
    duplicates_dropped: int
    polls: int
    first_local: str
    last_local: str
    span_h: float
    observed_h: float
    gaps: list[dict] = field(default_factory=list)        # gaps longer than the poll cap
    days: pd.DataFrame | None = None                      # observed hours per local day
    weekday_days: int = 0                                 # days with >= 12 h observed
    weekend_days: int = 0
    observed_h_by_daytype: dict = field(default_factory=dict)

    @property
    def coverage_ratio(self) -> float:
        return self.observed_h / self.span_h if self.span_h else 0.0


def load_events(con: duckdb.DuckDBPyConnection, data: Path, since: str | None) -> tuple[int, int]:
    """Load all batches, then drop exact duplicate events. Returns (files, dropped)."""
    n_files = bd.load(con, data, since)
    before = con.execute("SELECT count(*) FROM events").fetchone()[0]
    # Same type + timestamp + subject = same event, whichever file it came from.
    con.execute("""
        CREATE OR REPLACE TABLE events AS
        SELECT * FROM events
        QUALIFY row_number() OVER (
            PARTITION BY type, ts, bike, station, start_ts, run ORDER BY src) = 1
    """)
    after = con.execute("SELECT count(*) FROM events").fetchone()[0]
    return n_files, before - after


def build_vehicle_types(con: duckdb.DuckDBPyConnection) -> None:
    rows = [(vid, name, ff, prop, "cargo" if ff == "cargo_bicycle" else "standard",
             prop == "electric_assist") for vid, (name, ff, prop) in C.VEHICLE_TYPES.items()]
    con.execute("""CREATE OR REPLACE TABLE vehicle_types (
        vtype VARCHAR, name VARCHAR, form_factor VARCHAR, propulsion VARCHAR,
        vclass VARCHAR, is_electric BOOLEAN)""")
    con.executemany("INSERT INTO vehicle_types VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.execute("""
        CREATE OR REPLACE MACRO vclass_of(v) AS
            coalesce((SELECT vclass FROM vehicle_types t WHERE t.vtype = v), 'standard')
    """)


def build_poll_grid(con: duckdb.DuckDBPyConnection) -> None:
    """One row per distinct snapshot. `dt` = seconds this snapshot stands for."""
    cap = C.MAX_POLL_WEIGHT_S
    con.execute(f"""
        CREATE OR REPLACE TABLE poll_grid AS
        WITH p AS (SELECT DISTINCT ts FROM events WHERE type = 'poll'),
        q AS (SELECT ts, lead(ts) OVER (ORDER BY ts) AS next_ts FROM p),
        r AS (SELECT ts, next_ts,
                     least(coalesce(next_ts - ts, 60), {cap}) AS dt,
                     coalesce(next_ts - ts, 60) > {cap} AS gap_after,
                     local_ts(ts) AS t_local
              FROM q)
        SELECT *, hour(t_local) AS hour, CAST(t_local AS DATE) AS day,
               date_trunc('hour', t_local) AS hour_local
        FROM r
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE poll_grid AS
        SELECT *, {day_type_case('day')} AS day_type, {band_case('hour')} AS band
        FROM poll_grid
    """)


def build_station_hour(con: duckdb.DuckDBPyConnection) -> None:
    """Seconds active / empty / full per station and local hour.

    Station state is forward-filled onto every snapshot with an ASOF join.
    Every batch writes a full keyframe (station_key) at its first poll, so a
    state older than the latest keyframe means the station left the feed:
    it then counts as not observed.
    "Active" = renting and installed: a station switched off by the operator
    is neither starved nor saturated.
    "Full" needs a known capacity: most nextbike places in Mannheim are flex
    zones without docks, so saturation is undefined for them (NULL).
    """
    con.execute(f"""
        CREATE OR REPLACE TABLE station_hour AS
        WITH st AS (SELECT DISTINCT station FROM station_status),
        g AS (SELECT st.station, p.ts, p.dt, p.hour_local, p.day, p.hour, p.day_type, p.band
              FROM st CROSS JOIN poll_grid p),
        kf AS (SELECT DISTINCT ts AS kf_ts FROM events WHERE type = 'station_key'),
        f AS (SELECT g.*, s.ts AS s_ts, s.bikes, s.renting, s.installed
              FROM g ASOF LEFT JOIN station_status s ON g.station = s.station AND g.ts >= s.ts),
        k AS (SELECT f.*, kf.kf_ts FROM f ASOF LEFT JOIN kf ON f.ts >= kf.kf_ts),
        v AS (SELECT k.*, m.capacity,
                     (bikes IS NOT NULL AND s_ts >= coalesce(kf_ts, s_ts) AND renting AND installed) AS active
              FROM k LEFT JOIN stations m USING (station))
        SELECT station, hour_local, day, hour, day_type, band,
               {peak_case('hour', 'day_type')} AS is_peak,
               coalesce(sum(dt) FILTER (WHERE active), 0) AS s_active,
               coalesce(sum(dt) FILTER (WHERE active AND bikes = 0), 0) AS s_empty,
               CASE WHEN any_value(capacity) > 0 THEN
                    coalesce(sum(dt) FILTER (WHERE active AND bikes >= capacity), 0) END AS s_full,
               sum(bikes * dt) FILTER (WHERE active) / nullif(sum(dt) FILTER (WHERE active), 0)
                   AS mean_bikes
        FROM v GROUP BY ALL
    """)


def build_station_events(con: duckdb.DuckDBPyConnection) -> None:
    """Departures and arrivals as one table, with local-time attributes.

    These counts are exact even though bike_id rotates after every rental:
    a vanished id IS a pickup at that station, a new id IS a drop-off.
    Van flags (cluster_n, is_van, van_reason) are filled in by stage 2.
    """
    cap = C.MAX_POLL_WEIGHT_S
    con.execute(f"""
        CREATE OR REPLACE TABLE station_events AS
        WITH e AS (
            SELECT row_number() OVER (ORDER BY ts, type, bike) AS eid, type AS kind, ts, prev_ts,
                   bike, station, lat, lon, vtype, zone, coalesce(batch, 1) AS station_batch,
                   local_ts(ts) AS t_local
            FROM events WHERE type IN ('dep', 'arr')),
        g AS (SELECT ts, gap_s FROM events WHERE type = 'poll')
        SELECT e.*, vclass_of(vtype) AS vclass, hour(t_local) AS hour,
               CAST(t_local AS DATE) AS day, date_trunc('hour', t_local) AS hour_local,
               -- The event happened somewhere inside a collection gap: we know THAT it
               -- happened, not WHEN. Kept in totals, excluded from timing analyses.
               (coalesce(g.gap_s, 0) > {cap}
                OR (e.kind = 'dep' AND e.ts - coalesce(e.prev_ts, e.ts) > {cap})) AS in_gap
        FROM e LEFT JOIN g USING (ts)
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE station_events AS
        SELECT *, {day_type_case('day')} AS day_type, {band_case('hour')} AS band,
               NULL::INTEGER AS cluster_n, NULL::BOOLEAN AS is_van, NULL::VARCHAR AS van_reason
        FROM station_events
    """)


def coverage(con: duckdb.DuckDBPyConnection, files: int, dropped: int) -> Coverage:
    p = con.execute("""
        SELECT count(*), min(ts), max(ts), sum(dt), min(t_local)::VARCHAR, max(t_local)::VARCHAR
        FROM poll_grid""").fetchone()
    n, t0, t1, observed, first, last = p
    if not n:
        raise SystemExit("No poll rows found: is --data pointing at the data branch's data/ folder?")
    gaps = con.execute("""
        SELECT t_local::VARCHAR AS from_local, next_ts - ts AS gap_s
        FROM poll_grid WHERE gap_after AND next_ts IS NOT NULL ORDER BY ts""").df().to_dict("records")
    days = con.execute("""
        SELECT day, day_type, round(sum(dt) / 3600.0, 1) AS observed_h
        FROM poll_grid GROUP BY ALL ORDER BY day""").df()
    full = days[days.observed_h >= 12]
    by_type = days.groupby("day_type").observed_h.sum().round(1).to_dict()
    return Coverage(
        files=files,
        events=con.execute("SELECT count(*) FROM events").fetchone()[0],
        duplicates_dropped=dropped,
        polls=n, first_local=first, last_local=last,
        span_h=round((t1 - t0) / 3600, 1), observed_h=round(observed / 3600, 1),
        gaps=gaps, days=days,
        weekday_days=int((full.day_type == "weekday").sum()),
        weekend_days=int((full.day_type == "weekend").sum()),
        observed_h_by_daytype=by_type,
    )


def run(con: duckdb.DuckDBPyConnection, data: Path, since: str | None = None) -> Coverage:
    files, dropped = load_events(con, data, since)
    con.execute(bd.VIEWS)
    build_vehicle_types(con)
    build_poll_grid(con)
    build_station_hour(con)
    build_station_events(con)
    return coverage(con, files, dropped)
