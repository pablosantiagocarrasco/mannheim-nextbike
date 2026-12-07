# Offer & demand analysis pipeline

Six stages on top of the data the GitHub Actions collector writes to the `data`
branch. One command produces a Markdown report, an interactive map, charts,
GeoJSON layers and CSV tables.

| Stage | Module | What it does |
|---|---|---|
| 1 | `ingest.py` | Loads every `data/YYYY/MM/DD/*.jsonl.gz` with DuckDB, drops duplicate events, builds the observation grid (collection gaps count as "not observed"), labels standard vs cargo bikes |
| 2 | `trips.py` | Pairs pickups with drop-offs into trips, filters GPS jitter, tags van rebalancing, classifies trips as intra-Mannheim, Mannheim ↔ Ludwigshafen, Mannheim ↔ Heidelberg / VRN |
| 3 | `supply_demand.py` | Starvation and saturation rates, top-15 hotspots per time band and day type, estimated unmet pickups, net sources and sinks |
| 4 | `fleet.py` | Idle time between rentals (Kaplan-Meier), station Pareto, ghost-bike audit |
| 5 | `enrich.py` | DWD weather (Bright Sky API) and Stadt Mannheim Eco-Counter joins, optional and fail-soft |
| 6 | `outputs.py` | `map.html` (Folium), `charts.html` (Plotly), `report.md`, `stations.geojson`, `od_lines.geojson`, `tables/*.csv` |

Follow-up: `expansion.py` freezes a **VRNrad pre-relaunch baseline** (VRNrad starts
2027-03-01) and ranks 500 m cells in Mannheim for more capacity, new (virtual)
stations and pedelecs. Run it after the pipeline:

```bash
python -m analysis.offer_demand.expansion --db nextbike.duckdb
python -m analysis.offer_demand.expansion --db nextbike.duckdb --gtfs ~/Downloads/vrn_gtfs.zip   # + transit stops
```

The VRN GTFS feed (CC BY 4.0) is listed at https://mobidata-bw.de/dataset/soll-fahrplandaten-vrn.

All thresholds live in `config.py`, each with the reason for its value.

## Setup (once)

```bash
cd ~/Developer/mannheim-nextbike
git pull                                     # get this code
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-analysis.txt

# the collected data lives on the `data` branch: check it out next to the repo
git clone --branch data --single-branch https://github.com/pablosantiagocarrasco/mannheim-nextbike.git ../nextbike-data
```

## Run

```bash
git -C ../nextbike-data pull                 # fetch the newest batches
python -m analysis.offer_demand.run --data ../nextbike-data/data
open reports/latest/report.md reports/latest/map.html reports/latest/charts.html
```

It takes a few seconds for a day of data. Useful options:

| Option | Effect |
|---|---|
| `--since 2026-12-08` | load only days from that date |
| `--offline` | no network calls (weather / Eco-Counter come from `data/cache/` only) |
| `--skip-enrich` | skip stage 5 |
| `--counter-csv kab.csv` | join an hourly Eco-Counter export (any CSV with a timestamp and a count column) |
| `--counter-dataset <id>` | another counter for the monthly comparison, see `enrich.COUNTER_DATASETS` |
| `--out reports/2026-12-14` | keep a dated copy instead of `reports/latest` |
| `--db nextbike.duckdb` | where the DuckDB file goes. Every intermediate table stays in it: `duckdb nextbike.duckdb` |

Tables worth querying in the DuckDB file: `station_events` (every pickup and
drop-off with `is_van`, `in_gap`, `vclass`), `trips`, `station_hour`,
`station_rates`, `station_band`, `bike_spells`, `poll_grid`.

Tests: `python -m pytest tests/test_offer_demand.py -q` (a hand-built event stream
whose expected numbers can be checked by hand).

## What the data can and cannot say

* **bike_id changes after every rental** (nextbike_vn, GBFS 2.3). Station pickups
  and drop-offs are exact. Trips are a matching problem: each drop-off is paired
  with a plausible earlier pickup, and `match_confidence` = 1 / number of
  candidates. Origin-destination pairs and cross-border shares are therefore
  heuristic; the report puts them next to the high-confidence subset and next to
  the exact per-zone pickup/drop-off balance.
* **Rides per bike** cannot be computed, because no id survives a rental. The
  pipeline reports the fleet-level ratio and a Pareto curve over stations.
* **Idle time is exact**: one id is one parking spell. The ghost-bike rule uses
  that: an id still present after 48 h was not rented in 48 h.
* **Zones** come from the operator's `region_id` (195 Mannheim, 266 Ludwigshafen,
  194 Heidelberg). A Mannheim bounding box would catch Ludwigshafen across the Rhine.
* **Collection gaps**: rentals that happened while the collector was blind all
  appear in the first snapshot afterwards. They are tagged `in_gap`, kept in
  totals, and left out of hourly profiles, trips and van detection.
* **Van rebalancing** is inferred from bursts of pickups or drop-offs. Rider waves
  look the same at peak times (students arriving at Universität Schloss before
  08:00), so peak hours use a stricter rule. The report compares van-tagged
  pickups with van-tagged drop-offs as a sanity check.
* **Saturation** needs a station capacity, which the feed gives for about 40 % of
  places; the rest are flex zones where "full" is undefined.
* **Eco-Counter**: the city's open-data datasets hold *monthly* totals for
  2023-2025, not hourly counts, so only a monthly comparison is possible from the
  portal, and only once months overlap. For hourly work export the counts from
  the public Eco-Counter page and pass `--counter-csv`.
* **Short history**: the report opens with a data-sufficiency table. Weekday vs
  weekend splits need three days of each, the ghost rule needs 48 h, the weather
  effect needs a week of varying weather. Until then those sections say NOT YET.
