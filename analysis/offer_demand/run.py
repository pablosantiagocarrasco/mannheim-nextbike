#!/usr/bin/env python3
"""Run the whole offer & demand pipeline (stages 1-6).

    # from the repository root, with the data branch checked out next to it:
    python -m analysis.offer_demand.run --data ../nextbike-data/data

    python -m analysis.offer_demand.run --data ../nextbike-data/data --since 2026-12-07
    python -m analysis.offer_demand.run --data ../nextbike-data/data --offline      # no API calls
    python -m analysis.offer_demand.run --data ../nextbike-data/data --counter-csv kab_hourly.csv

Writes reports/latest/{report.md,map.html,charts.html,tables/*.csv} and the
DuckDB file (default nextbike.duckdb) with every intermediate table, so you
can keep exploring with `duckdb nextbike.duckdb`.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

import duckdb

from analysis.offer_demand import config as C
from analysis.offer_demand import enrich, fleet, ingest, outputs, supply_demand, trips

ROOT = Path(__file__).resolve().parents[2]
log = logging.getLogger("offer_demand")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="VRNnextbike Mannheim offer & demand pipeline")
    ap.add_argument("--data", type=Path, default=ROOT / "data",
                    help="folder with YYYY/MM/DD/*.jsonl.gz (the data branch's data/ folder)")
    ap.add_argument("--db", default=str(ROOT / "nextbike.duckdb"), help="DuckDB file (':memory:' ok)")
    ap.add_argument("--out", type=Path, default=ROOT / "reports" / "latest", help="output folder")
    ap.add_argument("--since", help="only load days >= YYYY-MM-DD")
    ap.add_argument("--cache-dir", type=Path, default=ROOT / "data" / "cache",
                    help="cache for weather / Eco-Counter downloads")
    ap.add_argument("--offline", action="store_true", help="no network calls; use the cache only")
    ap.add_argument("--skip-enrich", action="store_true", help="skip stage 5 entirely")
    ap.add_argument("--counter-csv", type=Path, help="hourly Eco-Counter export to join (optional)")
    ap.add_argument("--counter-dataset", default=enrich.COUNTER_DATASETS["Konrad-Adenauer-Brücke"],
                    help="opendatasoft dataset id of the counter for the monthly comparison")
    ap.add_argument("--no-map", action="store_true", help="skip map.html and charts.html")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")

    t0 = time.time()
    con = duckdb.connect(args.db)
    res: dict = {}

    log.info("stage 1: loading %s", args.data)
    cov = ingest.run(con, args.data, args.since)
    res["coverage"] = cov
    log.info("  %d files, %s events, %d snapshots, %.1f h observed of %.1f h span",
             cov.files, f"{cov.events:,}", cov.polls, cov.observed_h, cov.span_h)

    log.info("stage 2: trips and rebalancing")
    res["trips"] = trips.run(con)
    res["od"] = trips.od_pairs(con)

    log.info("stage 3: offer vs censored demand")
    res["sd"] = supply_demand.run(con)
    res["station_hour_top"] = con.execute(f"""
        WITH top AS (SELECT station FROM station_rates
                     WHERE zone = '{C.HOME_ZONE}' AND NOT dormant ORDER BY empty_h DESC LIMIT 25)
        SELECT s.name, h.hour_local, h.s_empty / nullif(h.s_active, 0) AS share_empty
        FROM station_hour h JOIN top USING (station) JOIN stations s USING (station)
        WHERE h.s_active > 0""").df()

    log.info("stage 4: fleet and ghost bikes")
    res["fleet"] = fleet.run(con, cov.span_h)

    if not args.skip_enrich:
        log.info("stage 5: weather and Eco-Counter%s", " (offline)" if args.offline else "")
        res["enrich"] = enrich.run(con, args.cache_dir, args.offline, args.counter_csv, args.counter_dataset)

    log.info("stage 6: outputs -> %s", args.out)
    args.out.mkdir(parents=True, exist_ok=True)
    banner = (f"Data {cov.first_local} to {cov.last_local}, {cov.observed_h} h observed. "
              + ("Short history: rankings describe this window, not typical days."
                 if cov.weekday_days < C.MIN_DAYS_PER_DAYTYPE else ""))
    map_ok = charts_ok = False
    if not args.no_map:
        outputs.build_map(res["sd"]["station_rates"], res["sd"]["sources_sinks"], res["od"],
                          res["sd"]["unmet"], args.out / "map.html", banner)
        outputs.build_charts(res, args.out / "charts.html", banner)
        map_ok = charts_ok = True
    tables = args.out / "tables"
    outputs.save_tables(res, tables)
    outputs.save_geo(res, args.out)
    outputs.write_report(res, args.out / "report.md", tables, map_ok, charts_ok)
    con.close()
    log.info("done in %.1f s: %s", time.time() - t0, args.out / "report.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
