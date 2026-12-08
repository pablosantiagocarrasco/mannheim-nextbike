#!/usr/bin/env python3
"""VRNrad baseline: where does Mannheim need new stations and pedelecs most?

VRNrad replaces VRNnextbike on 2027-03-01 (nextbike group as operator, VRN
GmbH as owner): region-wide 500+ stations, 3,300 bikes plus 1,000 pedelecs,
rentals in the myVRN app. This script freezes a PRE baseline from the data
we already collect and ranks 500 m grid cells in Mannheim on three scores:

  densify     an existing place runs out of bikes while riders still use it:
              estimated unmet pickups (stage 3) and the share of time empty.
              Answer: more capacity / more bikes here.
  new_station riders end trips away from any station (bikes parked outside a
              station, i.e. off-station drop-offs) and the cell centre is far
              from the nearest station. Answer: a new (virtual) station here.
  pedelec     trips starting here are long (straight-line distance) or cross
              the Rhine / go to Heidelberg. Answer: pedelecs here first.

Optional: --gtfs path/to/vrn_gtfs.zip (VRN timetable, CC BY 4.0, from
https://mobidata-bw.de/dataset/soll-fahrplandaten-vrn) adds the number of
tram / bus / rail stops per cell and the distance to the nearest stop, which
lets you separate transit feeders (high pickups next to a stop) from tram
replacement trips.

It also writes baseline_kpis.json (per station and per cell) so the same KPIs
can be computed after the relaunch for the pre/post comparison.

Run after the main pipeline (it reads the DuckDB file that run.py built):

    python -m analysis.offer_demand.run --data ../nextbike-data/data
    python -m analysis.offer_demand.expansion --db nextbike.duckdb
    python -m analysis.offer_demand.expansion --db nextbike.duckdb --gtfs ~/Downloads/vrn_gtfs.zip
"""

from __future__ import annotations

import argparse
import io
import json
import sys
import zipfile
from datetime import datetime
from pathlib import Path

import duckdb
import geopandas as gpd
import numpy as np
import pandas as pd

from analysis.offer_demand import config as C

ROOT = Path(__file__).resolve().parents[2]
CELL_M = 500                      # grid cell edge in metres (EPSG:25832, UTM 32N)
FAR_FROM_STATION_M = 250          # an off-station drop-off further than this is a "gap" signal
LONG_TRIP_M = 3000                # straight-line; ~4 km on the street: where pedelecs help


def to_cells(df: pd.DataFrame, lat="lat", lon="lon") -> gpd.GeoDataFrame:
    g = gpd.GeoDataFrame(df, geometry=gpd.points_from_xy(df[lon], df[lat]), crs="EPSG:4326").to_crs(25832)
    g["cx"] = (g.geometry.x // CELL_M).astype(int)
    g["cy"] = (g.geometry.y // CELL_M).astype(int)
    return g


def pct_rank(s: pd.Series) -> pd.Series:
    """0..1 rank; cells with no signal at all score 0."""
    r = s.rank(pct=True, method="average")
    return r.where(s > 0, 0.0).fillna(0.0)


def load_inputs(con: duckdb.DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    h = C.HOME_ZONE
    return {
        "stations": con.execute(f"""
            SELECT r.station, r.name, r.lat, r.lon, r.rider_pickups, r.rider_dropoffs,
                   r.starvation_all, r.starvation_peak, r.observed_h, r.dormant,
                   coalesce(u.est_unmet, 0) AS est_unmet_pickups,
                   coalesce(m.net_morning, 0) AS net_morning_peak
            FROM station_rates r
            LEFT JOIN (SELECT station, sum(est_unmet_pickups) AS est_unmet FROM station_band
                       WHERE pickups >= 1 GROUP BY 1) u USING (station)
            LEFT JOIN (SELECT station, sum(net_rider_per_day) AS net_morning FROM station_band
                       WHERE band = 'morning_peak' GROUP BY 1) m USING (station)
            WHERE r.zone = '{h}' AND r.lat IS NOT NULL""").df(),
        # drop-offs with no station: the rider parked where no station is
        "offstation": con.execute(f"""
            SELECT lat, lon, ts FROM station_events
            WHERE kind = 'arr' AND station IS NULL AND zone = '{h}' AND NOT is_van""").df(),
        "trips": con.execute(f"""
            SELECT start_lat AS lat, start_lon AS lon, distance_m, trip_class, match_confidence
            FROM trips WHERE is_rider_trip AND start_zone = '{h}' AND start_lat IS NOT NULL""").df(),
    }


def load_gtfs_stops(path: Path) -> pd.DataFrame:
    with zipfile.ZipFile(path) as z:
        name = next(n for n in z.namelist() if n.endswith("stops.txt"))
        stops = pd.read_csv(io.BytesIO(z.read(name)), dtype=str)
    stops = stops.dropna(subset=["stop_lat", "stop_lon"])
    stops["lat"] = stops.stop_lat.astype(float)
    stops["lon"] = stops.stop_lon.astype(float)
    # keep stations / platforms once per parent station where the feed has parents
    if "parent_station" in stops and stops.parent_station.notna().any():
        parents = stops[stops.get("location_type", "0").astype(str) == "1"]
        stops = parents if len(parents) else stops
    return stops[["stop_id", "stop_name", "lat", "lon"]]


def build_grid(inp: dict, stops: pd.DataFrame | None) -> gpd.GeoDataFrame:
    st = to_cells(inp["stations"])
    active = st[~st.dormant.fillna(False)]
    cells = active.groupby(["cx", "cy"]).agg(
        stations=("station", "count"), names=("name", lambda s: "; ".join(s.head(3))),
        rider_pickups=("rider_pickups", "sum"), rider_dropoffs=("rider_dropoffs", "sum"),
        est_unmet_pickups=("est_unmet_pickups", "sum"), mean_starvation=("starvation_all", "mean"),
        net_morning_peak=("net_morning_peak", "sum")).reset_index()

    # off-station drop-offs, with distance to the nearest active station
    off = inp["offstation"]
    if len(off):
        og = to_cells(off)
        nearest = gpd.sjoin_nearest(og, active[["geometry"]], distance_col="dist_m", how="left")
        nearest = nearest[~nearest.index.duplicated()]
        og["dist_station_m"] = nearest.dist_m
        far = og[og.dist_station_m > FAR_FROM_STATION_M]
        q = og.dist_station_m.quantile([0.5, 0.9]).round()
        print(f"off-station drop-offs in Mannheim: {len(og)}; distance to nearest station "
              f"median {q[0.5]:.0f} m, 90th pct {q[0.9]:.0f} m; {len(far)} beyond {FAR_FROM_STATION_M} m")
        offc = og.groupby(["cx", "cy"]).size().rename("offstation_dropoffs")
        farc = far.groupby(["cx", "cy"]).size().rename("offstation_far")
        cells = cells.merge(offc.reset_index(), on=["cx", "cy"], how="outer") \
                     .merge(farc.reset_index(), on=["cx", "cy"], how="outer")
    else:
        cells["offstation_dropoffs"] = 0
        cells["offstation_far"] = 0

    tr = inp["trips"]
    if len(tr):
        tg = to_cells(tr)
        tg["long"] = tg.distance_m >= LONG_TRIP_M
        tg["regional"] = tg.trip_class.isin(["mannheim_ludwigshafen", "mannheim_heidelberg_vrn"])
        tc = tg.groupby(["cx", "cy"]).agg(trips_started=("distance_m", "size"),
                                          median_trip_m=("distance_m", "median"),
                                          long_trips=("long", "sum"),
                                          regional_trips=("regional", "sum")).reset_index()
        cells = cells.merge(tc, on=["cx", "cy"], how="outer")

    num = cells.columns.difference(["cx", "cy", "names", "mean_starvation", "median_trip_m"])
    cells[num] = cells[num].fillna(0)
    cells["names"] = cells["names"].fillna("(no station)")

    # cell geometry + centre, distance from centre to nearest active station
    from shapely.geometry import box
    geom = [box(x * CELL_M, y * CELL_M, (x + 1) * CELL_M, (y + 1) * CELL_M) for x, y in zip(cells.cx, cells.cy)]
    grid = gpd.GeoDataFrame(cells, geometry=geom, crs=25832)
    centres = gpd.GeoDataFrame(geometry=grid.geometry.centroid, crs=25832)
    d = gpd.sjoin_nearest(centres, active[["geometry"]], distance_col="d", how="left")
    grid["centre_to_station_m"] = d[~d.index.duplicated()].d.round()

    if stops is not None and len(stops):
        sg = to_cells(stops)
        sc = sg.groupby(["cx", "cy"]).size().rename("transit_stops").reset_index()
        grid = grid.merge(sc, on=["cx", "cy"], how="left")
        grid["transit_stops"] = grid.transit_stops.fillna(0).astype(int)
        ds = gpd.sjoin_nearest(centres, sg[["geometry"]], distance_col="d", how="left")
        grid["centre_to_stop_m"] = ds[~ds.index.duplicated()].d.round()

    # --- scores (percentile ranks, so units do not matter) ---
    grid["densify_score"] = (0.7 * pct_rank(grid.est_unmet_pickups)
                             + 0.3 * pct_rank(grid.mean_starvation.fillna(0) * grid.rider_pickups)).round(3)
    gap = grid.offstation_far * np.clip(grid.centre_to_station_m / FAR_FROM_STATION_M, 0, 3)
    # only cells with at least one far-from-station drop-off can be new-station candidates;
    # near-miss returns (50-250 m from a station) point at station radius / GPS, not a gap
    grid["new_station_score"] = ((0.8 * pct_rank(gap) + 0.2 * pct_rank(grid.offstation_dropoffs))
                                 .where(grid.offstation_far > 0, 0.0)).round(3)
    grid["pedelec_score"] = (0.5 * pct_rank(grid.long_trips) + 0.3 * pct_rank(grid.regional_trips)
                             + 0.2 * pct_rank(grid.median_trip_m.fillna(0))).round(3)
    c = grid.geometry.centroid.to_crs(4326)
    grid["lat"], grid["lon"] = c.y.round(5), c.x.round(5)
    grid["priority"] = grid[["densify_score", "new_station_score", "pedelec_score"]].idxmax(axis=1) \
        .str.replace("_score", "")
    grid.loc[grid[["densify_score", "new_station_score", "pedelec_score"]].max(axis=1) == 0, "priority"] = "none"
    return grid.to_crs(4326)


def baseline_kpis(con: duckdb.DuckDBPyConnection, grid: gpd.GeoDataFrame) -> dict:
    cov = con.execute("""SELECT min(t_local)::VARCHAR, max(t_local)::VARCHAR, round(sum(dt) / 3600.0, 1)
                         FROM poll_grid""").fetchone()
    st = con.execute(f"""
        SELECT station, name, observed_h, starvation_all, starvation_peak, rider_pickups, rider_dropoffs,
               round(rider_pickups / nullif(observed_h, 0), 3) AS pickups_per_observed_h
        FROM station_rates WHERE zone = '{C.HOME_ZONE}'""").df()
    return {
        "created": datetime.now().isoformat(timespec="seconds"),
        "window_local": [cov[0], cov[1]], "observed_h": cov[2],
        "note": "PRE baseline for the VRNrad relaunch on 2027-03-01. Compare like with like: same "
                "KPIs, same clock hours and day types, seasonally adjusted (Eco-Counter / prior-year months).",
        "stations": st.to_dict("records"),
        "cells": grid.drop(columns="geometry").to_dict("records"),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="VRNrad baseline: expansion and pedelec priority grid")
    ap.add_argument("--db", default=str(ROOT / "nextbike.duckdb"))
    ap.add_argument("--out", type=Path, default=ROOT / "reports" / "latest" / "expansion")
    ap.add_argument("--gtfs", type=Path, help="VRN GTFS zip (optional): adds transit stops per cell")
    ap.add_argument("--top", type=int, default=10)
    args = ap.parse_args(argv)

    con = duckdb.connect(args.db, read_only=True)
    inp = load_inputs(con)
    stops = load_gtfs_stops(args.gtfs) if args.gtfs else None
    grid = build_grid(inp, stops)
    args.out.mkdir(parents=True, exist_ok=True)

    cols = ["names", "stations", "rider_pickups", "est_unmet_pickups", "mean_starvation", "offstation_dropoffs",
            "offstation_far", "centre_to_station_m", "trips_started", "long_trips", "regional_trips",
            "median_trip_m", "densify_score", "new_station_score", "pedelec_score", "priority"]
    if "transit_stops" in grid:
        cols += ["transit_stops", "centre_to_stop_m"]
    grid[cols + ["lat", "lon"]].sort_values("densify_score", ascending=False).to_csv(args.out / "cells.csv", index=False)
    grid.to_file(args.out / "cells.geojson", driver="GeoJSON")
    (args.out / "baseline_kpis.json").write_text(json.dumps(baseline_kpis(con, grid), indent=1, default=str))

    pd.set_option("display.width", 200)
    for score, label in (("densify_score", "More bikes / capacity at existing places"),
                         ("new_station_score", "New (virtual) station candidates"),
                         ("pedelec_score", "Pedelecs first")):
        top = grid[grid[score] > 0].sort_values(score, ascending=False).head(args.top)
        print(f"\n== {label} (top {len(top)} cells of {CELL_M} m)")
        print(top[["names", "lat", "lon", score, "rider_pickups", "est_unmet_pickups", "offstation_far",
                   "centre_to_station_m", "long_trips", "regional_trips"]].to_string(index=False))
    print(f"\nwrote {args.out}/cells.csv, cells.geojson, baseline_kpis.json")
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
