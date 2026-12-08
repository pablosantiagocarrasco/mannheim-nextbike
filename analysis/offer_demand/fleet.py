"""Stage 4: fleet utilisation and the ghost-bike health audit.

What bike_id rotation allows and forbids
---------------------------------------
nextbike_vn issues a new bike_id after every rental. So:

* "rides per bike" and a per-bike Pareto curve are NOT computable: no id
  lives through two rentals, and the physical bike number is not in GBFS.
  We report the fleet-level ratio (rider trips per day / bikes in the area)
  and a Pareto curve over STATIONS instead (exact).
* Idle time IS exact: one id = one parking spell between two rentals. The
  spell starts when the id appears (arr / enter, or the first keyframe, which
  is left-censored) and ends when it vanishes (dep / leave). Spells still
  running at the last snapshot are right-censored; we use a Kaplan-Meier
  estimator so they are not mistaken for short ones.
* Ghost detection is actually helped by rotation: an id that is still there
  after 48 h has, by construction, not been rented in 48 h. An operator move
  (`mov` >= 150 m) restarts the idle clock; a 50-150 m `snap` (GPS fix
  re-assigned onto a station) does not.

Ghost / likely broken = idle >= GHOST_MIN_PARKED_H at a hub station while at
least GHOST_MIN_NEIGHBOUR_DEPARTURES other bikes were rented there in the
meantime. Hubs = name match (Hauptbahnhof, Marktplatz, Paradeplatz,
Universität, Schloss, the Wasserturm area) plus the busiest 10 % of stations.
With less than 48 h of history nothing can qualify; a watchlist with a lower
threshold is shown instead and clearly labelled as such.
"""

from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd

from analysis.offer_demand import config as C


def build_spells(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """One row per bike id = one parking spell (see module docstring)."""
    last_ts = con.execute("SELECT max(ts) FROM poll_grid").fetchone()[0]
    baselines = {r[0] for r in con.execute(
        "SELECT ts FROM events WHERE type = 'poll' AND baseline").fetchall()}
    ev = con.execute("""
        SELECT type, ts, bike, station, zone, vtype, since_ts, disabled
        FROM events
        WHERE type IN ('bike_key', 'arr', 'enter', 'dep', 'leave', 'mov', 'snap', 'flag')
          AND bike IS NOT NULL
        ORDER BY bike, ts, CASE type WHEN 'bike_key' THEN 0 WHEN 'arr' THEN 0 WHEN 'enter' THEN 0
                                     WHEN 'dep' THEN 2 WHEN 'leave' THEN 2 ELSE 1 END""").df()
    vclass = dict(con.execute("SELECT vtype, vclass FROM vehicle_types").fetchall())

    rows = []
    for bike, g in ev.groupby("bike", sort=False):
        s = None
        for r in g.itertuples(index=False):
            t = r.type
            if t in ("arr", "enter", "bike_key") and s is None:
                since = int(r.since_ts) if t == "bike_key" and pd.notna(r.since_ts) else int(r.ts)
                s = dict(bike=bike, station=r.station, zone=r.zone, vtype=r.vtype,
                         start_ts=since, idle_since_ts=since,
                         left_censored=(t == "bike_key" and since in baselines),
                         disabled=bool(r.disabled) if pd.notna(r.disabled) else False,
                         moves=0)
            elif s is None:
                continue                      # id seen first via a move/flag: no anchor
            elif t == "bike_key":
                s["station"] = r.station or s["station"]
                if pd.notna(r.disabled):
                    s["disabled"] = bool(r.disabled)
            elif t == "mov":
                s.update(station=r.station, zone=r.zone or s["zone"], idle_since_ts=int(r.ts))
                s["moves"] += 1
            elif t == "snap":
                s["station"] = r.station or s["station"]
            elif t == "flag":
                s["disabled"] = bool(r.disabled)
            elif t in ("dep", "leave"):
                s.update(end_ts=int(r.ts), end_kind=t)
                rows.append(s)
                s = None
        if s is not None:
            s.update(end_ts=last_ts, end_kind="open")
            rows.append(s)

    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["right_censored"] = df.end_kind == "open"
    df["dwell_h"] = (df.end_ts - df.start_ts) / 3600
    df["idle_h"] = (df.end_ts - df.idle_since_ts) / 3600
    df["vclass"] = df.vtype.map(vclass).fillna("standard")
    con.register("_spells", df)
    con.execute("CREATE OR REPLACE TABLE bike_spells AS SELECT * FROM _spells")
    con.unregister("_spells")
    return df


def kaplan_meier(durations: np.ndarray, observed: np.ndarray) -> pd.DataFrame:
    """Survival curve S(t) for right-censored durations (no extra dependency)."""
    order = np.argsort(durations)
    d, e = durations[order], observed[order].astype(bool)
    times = np.unique(d[e])
    at_risk = np.array([(d >= t).sum() for t in times])
    events = np.array([((d == t) & e).sum() for t in times])
    surv = np.cumprod(1 - events / at_risk)
    return pd.DataFrame({"t_h": np.r_[0, times], "survival": np.r_[1.0, surv],
                         "at_risk": np.r_[len(d), at_risk]})


def km_quantile(km: pd.DataFrame, q: float) -> float | None:
    """Time by which a share q of spells has ended (None if never reached)."""
    hit = km[km.survival <= 1 - q]
    return float(hit.t_h.iloc[0]) if len(hit) else None


def dwell_summary(spells: pd.DataFrame) -> dict:
    """Idle-time distribution from spells that started inside the window."""
    s = spells[~spells.left_censored & (spells.vclass == "standard")]
    if len(s) < 20:
        return {"n": len(s), "km": None}
    km = kaplan_meier(s.dwell_h.to_numpy(), (~s.right_censored).to_numpy())
    return {
        "n": len(s), "n_closed": int((~s.right_censored).sum()), "km": km,
        "median_h": km_quantile(km, 0.5), "p25_h": km_quantile(km, 0.25),
        "p75_h": km_quantile(km, 0.75),
        "max_observable_h": float(s.dwell_h.max()),
    }


def fleet_ratio(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Rider trips per bike per observed day, per zone (the only valid 'rides per bike')."""
    return con.execute(f"""
        WITH p AS (SELECT avg(study_bikes) AS study_bikes, sum(dt) / 3600.0 AS observed_h FROM polls
              JOIN poll_grid USING (ts)),
        t AS (SELECT count(*) FILTER (WHERE kind = 'dep' AND NOT is_van AND NOT in_gap) AS rider_pickups,
                     count(*) FILTER (WHERE kind = 'dep' AND in_gap AND NOT is_van) AS gap_pickups
              FROM station_events)
        SELECT round(p.study_bikes) AS bikes_in_study_area, round(p.observed_h, 1) AS observed_h,
               t.rider_pickups, t.gap_pickups,
               round(t.rider_pickups / (p.observed_h / 24.0) / p.study_bikes, 2)
                   AS rider_pickups_per_bike_per_day
        FROM p, t""").df()


def station_pareto(con: duckdb.DuckDBPyConnection) -> tuple[pd.DataFrame, dict]:
    """Lorenz curve of rider pickups over Mannheim stations (exact)."""
    df = con.execute(f"""
        SELECT name, rider_pickups FROM station_rates
        WHERE zone = '{C.HOME_ZONE}' AND NOT dormant ORDER BY rider_pickups DESC""").df()
    total = df.rider_pickups.sum()
    if total == 0:
        return df, {}
    df["cum_share_pickups"] = df.rider_pickups.cumsum() / total
    df["cum_share_stations"] = np.arange(1, len(df) + 1) / len(df)
    n80 = int((df.cum_share_pickups < 0.8).sum()) + 1
    return df, {"stations": len(df), "stations_for_80pct": n80,
                "share_for_80pct": round(n80 / len(df), 3), "total_pickups": int(total)}


def hubs(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return con.execute(f"""
        WITH r AS (SELECT *, percent_rank() OVER (ORDER BY rider_pickups) AS pr FROM station_rates
                   WHERE zone = '{C.HOME_ZONE}')
        SELECT station, name, rider_pickups,
               regexp_matches(lower(name), '{C.HUB_NAME_REGEX}') AS name_hub,
               pr >= {1 - C.HUB_TOP_TURNOVER_SHARE} AS turnover_hub
        FROM r
        WHERE regexp_matches(lower(name), '{C.HUB_NAME_REGEX}') OR pr >= {1 - C.HUB_TOP_TURNOVER_SHARE}
        ORDER BY rider_pickups DESC""").df()


def ghost_audit(con: duckdb.DuckDBPyConnection, min_idle_h: float) -> pd.DataFrame:
    """Open spells at hubs idle >= min_idle_h, with neighbour turnover meanwhile."""
    h = hubs(con)
    con.register("_hubs", h)
    df = con.execute(f"""
        SELECT s.bike, h.name AS station_name, s.vclass, s.disabled, s.moves,
               round(s.idle_h, 1) AS idle_h, s.left_censored,
               local_ts(s.idle_since_ts) AS idle_since_local,
               (SELECT count(*) FROM station_events e
                 WHERE e.station = s.station AND e.kind = 'dep' AND NOT e.is_van
                   AND e.ts > s.idle_since_ts AND e.bike <> s.bike) AS neighbour_pickups,
               s.station
        FROM bike_spells s JOIN _hubs h USING (station)
        WHERE s.right_censored AND s.idle_h >= {min_idle_h}
        ORDER BY s.idle_h DESC, neighbour_pickups DESC""").df()
    con.unregister("_hubs")
    # Cargo bikes wait at their cargo stations by design (and see little winter
    # use), so only standard bikes can qualify; cargo rows stay for information.
    df["qualifies_ghost"] = (df.vclass == "standard") & (df.idle_h >= C.GHOST_MIN_PARKED_H) & (
        df.neighbour_pickups >= C.GHOST_MIN_NEIGHBOUR_DEPARTURES)
    return df


def disabled_now(spells: pd.DataFrame, con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    names = dict(con.execute("SELECT station, name FROM stations").fetchall())
    d = spells[spells.right_censored & spells.disabled].copy()
    d["station_name"] = d.station.map(names)
    return d[["bike", "station_name", "zone", "vclass", "idle_h"]].sort_values("idle_h", ascending=False)


def run(con: duckdb.DuckDBPyConnection, observed_span_h: float) -> dict:
    spells = build_spells(con)
    pareto, pareto_stats = station_pareto(con)
    ghost_ready = observed_span_h >= C.GHOST_MIN_PARKED_H
    audit = ghost_audit(con, C.GHOST_MIN_PARKED_H if ghost_ready else C.WATCHLIST_MIN_PARKED_H)
    return {
        "spells": spells,
        "dwell": dwell_summary(spells),
        "fleet_ratio": fleet_ratio(con),
        "pareto": pareto, "pareto_stats": pareto_stats,
        "hubs": hubs(con),
        "ghost_ready": ghost_ready,
        "ghost_audit": audit,
        "disabled_now": disabled_now(spells, con),
    }
