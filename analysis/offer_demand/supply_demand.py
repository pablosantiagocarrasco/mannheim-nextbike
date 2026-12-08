"""Stage 3: offer vs censored demand (stockouts, saturation, sources and sinks).

Definitions (all time-weighted on the observation grid from stage 1, so
collection gaps count as "not observed", never as "empty"):

starvation rate   share of ACTIVE station time with 0 bikes available.
                  `starvation_peak` restricts it to peak hours (weekday
                  07-10 and 16-19, weekend 11-18; see config).
saturation rate   share of active time with bikes >= capacity. Only defined
                  where the feed gives a capacity: most nextbike places in
                  Mannheim are flex zones with no docks, which cannot overflow
                  in the GBFS sense.
dormant           empty >= 95 % of the time AND no rider pickup or drop-off in
                  the whole window: seasonal, closed or never-stocked places.
                  Their emptiness is an operations question, not demand
                  evidence, so they are ranked separately.
unmet departures  censored demand estimate. A station's rider departure rate
                  while it HAS bikes, per band and day type, shrunk towards
                  the zone's rate (empirical Bayes, SHRINK_PSEUDO_HOURS), times
                  the hours it was empty. Assumes demand while empty would
                  look like demand while stocked; with little history it is
                  an order of magnitude, not a forecast.
net flow          rider drop-offs minus rider pickups (van events excluded,
                  gap events excluded), per observed day. Negative = source
                  (loses bikes), positive = sink (accumulates bikes). Van
                  flows are reported next to it: they show where the operator
                  already compensates.
"""

from __future__ import annotations

import duckdb
import pandas as pd

from analysis.offer_demand import config as C

RIDER = "NOT is_van AND NOT in_gap"


def station_rates(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    con.execute(f"""
        CREATE OR REPLACE TABLE station_rates AS
        WITH h AS (
            SELECT station,
                   sum(s_active) / 3600.0 AS observed_h,
                   sum(s_empty) / 3600.0 AS empty_h,
                   sum(s_active) FILTER (WHERE is_peak) / 3600.0 AS peak_observed_h,
                   sum(s_empty) FILTER (WHERE is_peak) / 3600.0 AS peak_empty_h,
                   sum(s_full) / 3600.0 AS full_h,
                   sum(mean_bikes * s_active) / nullif(sum(s_active), 0) AS mean_bikes,
                   count(DISTINCT day) FILTER (WHERE s_active > 0) AS days_observed
            FROM station_hour GROUP BY station),
        f AS (
            SELECT station,
                   count(*) FILTER (WHERE kind = 'dep' AND {RIDER} AND vclass = 'standard') AS rider_pickups,
                   count(*) FILTER (WHERE kind = 'arr' AND {RIDER} AND vclass = 'standard') AS rider_dropoffs,
                   count(*) FILTER (WHERE vclass = 'cargo' AND NOT is_van) AS cargo_events,
                   count(*) FILTER (WHERE kind = 'dep' AND is_van) AS van_pickups,
                   count(*) FILTER (WHERE kind = 'arr' AND is_van) AS van_dropoffs,
                   count(*) FILTER (WHERE in_gap AND NOT is_van) AS gap_events
            FROM station_events WHERE station IS NOT NULL GROUP BY station)
        SELECT s.station, s.name, s.zone, s.capacity, s.virtual, s.lat, s.lon,
               round(h.observed_h, 2) AS observed_h, h.days_observed,
               round(h.mean_bikes, 2) AS mean_bikes,
               round(h.empty_h / nullif(h.observed_h, 0), 3) AS starvation_all,
               round(h.peak_empty_h / nullif(h.peak_observed_h, 0), 3) AS starvation_peak,
               round(h.peak_observed_h, 2) AS peak_observed_h,
               round(h.full_h / nullif(h.observed_h, 0), 3) AS saturation,
               round(h.empty_h, 2) AS empty_h,
               coalesce(f.rider_pickups, 0) AS rider_pickups,
               coalesce(f.rider_dropoffs, 0) AS rider_dropoffs,
               coalesce(f.van_pickups, 0) AS van_pickups,
               coalesce(f.van_dropoffs, 0) AS van_dropoffs,
               coalesce(f.cargo_events, 0) AS cargo_events,
               coalesce(f.gap_events, 0) AS gap_events,
               (h.empty_h / nullif(h.observed_h, 0) >= {C.DORMANT_EMPTY_SHARE}
                AND coalesce(f.rider_pickups, 0) + coalesce(f.rider_dropoffs, 0)
                    + coalesce(f.gap_events, 0) = 0) AS dormant
        FROM stations s JOIN h USING (station) LEFT JOIN f USING (station)
    """)
    return con.execute("SELECT * FROM station_rates ORDER BY zone, name").df()


def band_cells(con: duckdb.DuckDBPyConnection) -> None:
    """Station x band x day type: observed / empty hours, rider flows, unmet estimate."""
    k = C.SHRINK_PSEUDO_HOURS
    con.execute(f"""
        CREATE OR REPLACE TABLE station_band AS
        WITH h AS (
            SELECT station, band, day_type,
                   sum(s_active) / 3600.0 AS observed_h,
                   sum(s_empty) / 3600.0 AS empty_h,
                   count(DISTINCT day) FILTER (WHERE s_active > 0) AS n_days
            FROM station_hour GROUP BY ALL),
        f AS (
            SELECT station, band, day_type,
                   count(*) FILTER (WHERE kind = 'dep' AND {RIDER} AND vclass = 'standard') AS pickups,
                   count(*) FILTER (WHERE kind = 'arr' AND {RIDER} AND vclass = 'standard') AS dropoffs,
                   count(*) FILTER (WHERE kind = 'dep' AND is_van) AS van_pickups,
                   count(*) FILTER (WHERE kind = 'arr' AND is_van) AS van_dropoffs
            FROM station_events WHERE station IS NOT NULL GROUP BY ALL),
        j AS (
            SELECT h.*, s.name, s.zone, s.lat, s.lon,
                   coalesce(f.pickups, 0) AS pickups, coalesce(f.dropoffs, 0) AS dropoffs,
                   coalesce(f.van_pickups, 0) AS van_pickups, coalesce(f.van_dropoffs, 0) AS van_dropoffs,
                   greatest(h.observed_h - h.empty_h, 0) AS stocked_h
            FROM h JOIN stations s USING (station) LEFT JOIN f USING (station, band, day_type)),
        z AS (  -- zone prior: pickups per stocked station-hour
            SELECT zone, band, day_type, sum(pickups) / nullif(sum(stocked_h), 0) AS zone_rate
            FROM j GROUP BY ALL)
        SELECT j.*, z.zone_rate,
               (j.pickups + {k} * coalesce(z.zone_rate, 0)) / (j.stocked_h + {k}) AS rate_when_stocked,
               j.empty_h * (j.pickups + {k} * coalesce(z.zone_rate, 0)) / (j.stocked_h + {k})
                   AS est_unmet_pickups,
               j.empty_h / nullif(j.observed_h, 0) AS starvation,
               (j.dropoffs - j.pickups) / nullif(j.n_days, 0) AS net_rider_per_day,
               (j.van_dropoffs - j.van_pickups) / nullif(j.n_days, 0) AS net_van_per_day,
               j.n_days >= {C.MIN_DAYS_PER_DAYTYPE} AS sufficient
        FROM j LEFT JOIN z USING (zone, band, day_type)
    """)


def _band_order() -> str:
    return "CASE band " + " ".join(f"WHEN '{b}' THEN {i}" for i, (b, _, _) in enumerate(C.BANDS)) + " END"


def hotspots(con: duckdb.DuckDBPyConnection, top_n: int = C.TOP_N_HOTSPOTS) -> pd.DataFrame:
    """Top-N starvation hotspots per band and day type in Mannheim.

    Dormant stations are excluded; ranked by starvation share, ties broken by
    estimated unmet pickups (demand evidence). Cells with less than one
    observed hour are skipped.
    """
    return con.execute(f"""
        SELECT day_type, band, rank, name, round(100 * starvation, 1) AS starvation_pct,
               round(empty_h, 1) AS empty_h, round(observed_h, 1) AS observed_h, n_days,
               pickups, round(est_unmet_pickups, 1) AS est_unmet_pickups, sufficient, station
        FROM (
            SELECT b.*, row_number() OVER (PARTITION BY day_type, band
                       ORDER BY starvation DESC, est_unmet_pickups DESC) AS rank
            FROM station_band b JOIN (SELECT station, dormant FROM station_rates) r USING (station)
            WHERE b.zone = '{C.HOME_ZONE}' AND NOT r.dormant AND b.observed_h >= 1)
        WHERE rank <= {top_n}
        ORDER BY day_type, {_band_order()}, rank""").df()


def unmet_ranking(con: duckdb.DuckDBPyConnection, top_n: int = C.TOP_N_HOTSPOTS) -> pd.DataFrame:
    """Where an empty station most likely cost rides: station x band x day type."""
    return con.execute(f"""
        SELECT name, day_type, band, round(est_unmet_pickups, 1) AS est_unmet_pickups,
               round(100 * starvation, 1) AS starvation_pct, round(empty_h, 1) AS empty_h,
               pickups, round(stocked_h, 1) AS stocked_h,
               round(rate_when_stocked, 2) AS pickups_per_stocked_h, n_days, sufficient, station
        FROM station_band b JOIN (SELECT station, dormant FROM station_rates) r USING (station)
        -- at least one observed rider pickup in the cell: without it the estimate
        -- would be the zone prior alone, i.e. no evidence about this station
        WHERE b.zone = '{C.HOME_ZONE}' AND NOT r.dormant AND est_unmet_pickups > 0 AND pickups >= 1
        ORDER BY est_unmet_pickups DESC LIMIT {top_n}""").df()


def sources_sinks(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Per Mannheim station and band: net rider flow per day plus the van flow."""
    return con.execute(f"""
        SELECT name, day_type, band, n_days, pickups, dropoffs,
               round(net_rider_per_day, 1) AS net_rider_per_day,
               round(net_van_per_day, 1) AS net_van_per_day,
               CASE WHEN net_rider_per_day <= -2 THEN 'source'
                    WHEN net_rider_per_day >= 2 THEN 'sink' ELSE 'balanced' END AS role,
               sufficient, station, lat, lon
        FROM station_band
        WHERE zone = '{C.HOME_ZONE}' AND pickups + dropoffs > 0
        ORDER BY day_type, {_band_order()}, net_rider_per_day""").df()


def zone_balance(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Exact rider pickups vs drop-offs per zone (no trip pairing involved).

    If a zone loses more bikes to riders than it receives, at least that many
    rides left it: an exact lower bound for cross-border flows to check the
    heuristic trip classes against.
    """
    return con.execute(f"""
        SELECT zone,
               count(*) FILTER (WHERE kind = 'dep' AND {RIDER}) AS rider_pickups,
               count(*) FILTER (WHERE kind = 'arr' AND {RIDER}) AS rider_dropoffs,
               count(*) FILTER (WHERE kind = 'arr' AND {RIDER})
                 - count(*) FILTER (WHERE kind = 'dep' AND {RIDER}) AS net_rider,
               count(*) FILTER (WHERE kind = 'arr' AND is_van)
                 - count(*) FILTER (WHERE kind = 'dep' AND is_van) AS net_van
        FROM station_events GROUP BY zone ORDER BY rider_pickups DESC""").df()


def hourly_profile(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Mannheim pickups / drop-offs per local hour, normalised by observed time."""
    return con.execute(f"""
        WITH obs AS (SELECT hour_local, sum(dt) / 3600.0 AS observed_frac
                     FROM poll_grid GROUP BY 1),
        ev AS (SELECT hour_local,
                      count(*) FILTER (WHERE kind = 'dep' AND {RIDER}) AS rider_pickups,
                      count(*) FILTER (WHERE kind = 'arr' AND {RIDER}) AS rider_dropoffs,
                      count(*) FILTER (WHERE is_van) AS van_events
               FROM station_events WHERE zone = '{C.HOME_ZONE}' GROUP BY 1),
        emp AS (SELECT hour_local, sum(s_empty) / nullif(sum(s_active), 0) AS share_empty
                FROM station_hour h JOIN station_rates r USING (station)
                WHERE r.zone = '{C.HOME_ZONE}' AND NOT r.dormant GROUP BY 1)
        SELECT o.hour_local, round(o.observed_frac, 3) AS observed_frac,
               coalesce(rider_pickups, 0) AS rider_pickups,
               coalesce(rider_dropoffs, 0) AS rider_dropoffs, coalesce(van_events, 0) AS van_events,
               round(coalesce(rider_pickups, 0) / nullif(o.observed_frac, 0), 1) AS pickups_per_full_hour,
               round(100 * share_empty, 1) AS pct_station_time_empty
        FROM obs o LEFT JOIN ev USING (hour_local) LEFT JOIN emp USING (hour_local)
        ORDER BY hour_local""").df()


def run(con: duckdb.DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    rates = station_rates(con)
    band_cells(con)
    return {
        "station_rates": rates,
        "hotspots": hotspots(con),
        "unmet": unmet_ranking(con),
        "sources_sinks": sources_sinks(con),
        "zone_balance": zone_balance(con),
        "hourly": hourly_profile(con),
        "dormant": rates[rates.dormant.fillna(False)][["name", "zone", "observed_h", "starvation_all"]],
    }
