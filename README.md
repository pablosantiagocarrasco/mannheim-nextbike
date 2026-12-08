# Mannheim VRNnextbike: Phase 1 MVP

There are two ways to collect data:
- **GitHub Actions batch collector** (`collector/`, `.github/workflows/`). It writes daily-foldered JSONL.gz files to a `data` branch, and `analysis/build_duckdb.py` analyses them. See [collector/README.md](collector/README.md) for setup and the push steps.
- **Local SQLite poller** (`ingestion/poller.py`), described below.

**Offer & demand analysis** of the collected data (starvation hotspots, unmet demand, sources and sinks, trip classes, ghost bikes, map and report): `python -m analysis.offer_demand.run --data ../nextbike-data/data`. Setup and caveats: [analysis/offer_demand/README.md](analysis/offer_demand/README.md).

This phase runs a live GBFS v2 poller that writes to SQLite and infers trips, stockouts and van-rebalancing flags for Mannheim. Ludwigshafen and Heidelberg are tracked too, so cross-border flows show up.

```
mannheim-nextbike/
├── ingestion/
│   ├── gbfs_common.py     shared HTTP client (retries, 429 backoff), zones, haversine
│   ├── poller.py          60 s poller -> data/nextbike.db
│   └── check_live.py      one-off live sanity check (no DB)
├── tests/test_poller_inference.py   offline tests with a scripted fake feed
├── analysis/offer_demand/ six-stage offer & demand pipeline (DuckDB, Folium, Plotly)
├── analysis/sql/starter_queries.sql  first queries to run on the DB
├── analysis/notebooks/    Phase 2
├── webapp/bike_alert/     Track B (FastAPI backend + Leaflet frontend), later
├── data/                  nextbike.db and optional data/raw/ archives (git-ignored)
└── logs/
```

## Setup (macOS / Linux, Python >= 3.10)

```bash
cd ~/Developer/mannheim-nextbike
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt      # requests, urllib3, duckdb, pytest (pinned)
```

## 1. Check the live feed right now

```bash
python ingestion/check_live.py                     # zones, stockouts, fullest stations, bike counts
python ingestion/check_live.py --csv mannheim_stations.csv
python ingestion/check_live.py --rotation-test 900 # 15 min: does nextbike rotate bike_ids?
```

## 2. Run the poller

```bash
python ingestion/poller.py                  # forever, every 60 s; Ctrl-C stops cleanly
python ingestion/poller.py --once           # a single poll (for cron)
python ingestion/poller.py --archive-raw    # also keep gzipped raw JSON (~60 MB/day)
```

To keep it running after you close the terminal:
`nohup python ingestion/poller.py >> logs/poller.log 2>&1 &`

The poller is restart-safe. It keeps its state in the DB, and after a gap longer than 5 minutes (`--max-gap`) it starts a fresh baseline instead of inventing trips across the outage.

Expect roughly 15 MB/day of station snapshots and 60–80 MB/day of bike snapshots. Bike snapshots are pruned after 14 days (`--retention-days`, 0 = keep everything).

## 3. Look at the data

```bash
sqlite3 data/nextbike.db < analysis/sql/starter_queries.sql
python -m pytest tests -q        # 8 offline tests (poller inference + collector end to end)
```

## Tables

| table | what it holds |
|---|---|
| `stations` | station master data, with `region_id` and `zone` (mannheim / ludwigshafen / heidelberg / other) |
| `station_snapshots` | one row per station per poll, study area only |
| `bike_snapshots` | one row per bike per poll, study area only |
| `inferred_trips` | departures, arrivals and pairs, with `match_method`, `match_confidence` and the rebalance flags |
| `stockout_events` | spells with 0 bikes while the station is installed and renting, with left/right-censoring flags |
| `bike_state`, `poll_log`, `meta` | poller state and an audit trail of every poll |

## Things to know (checked on the live feed, 6 Dec 2026)

- **bike_id is rotated after every rental.** The feed is GBFS 2.3. Over 16 minutes, 51 ids disappeared and 61 new ids appeared, and none of the ids that disappeared came back. So "same bike_id reappears" almost never happens here. Exact facts are which bike left which station and when, and which new bike appeared where. Pairing a departure with an arrival is a heuristic: same vehicle type, plausible speed, closest to 12 km/h. Each pair is labelled `match_method='id_rotation'` with `match_confidence = 1/candidates`. Station-level demand and stockouts are exact either way. If the id ever does come back, it is matched exactly (`same_id`).
- **Mannheim is defined by `region_id` 195, not a bounding box.** A Mannheim bbox contains 144 stations, but only 103 are Mannheim. The rest are in Ludwigshafen across the Rhine. Free-floating bikes are given the region of the nearest station within 2 km.
- **GPS flicker.** A docked bike can jump about 170 m to a raw GPS fix for one poll and then jump back. Moves of 50 m or more only count once the bike has stayed at the new position for 2 polls. Moves under 50 m are jitter.
- **Van rebalancing is flagged, not removed.** A trip gets `rebalance_suspect=1` when 3 or more bikes leave or arrive at one station in the same poll, or when the implied speed is over 25 km/h.
- **Data-quality guards.** A poll is skipped when the feed hasn't refreshed, or when the bike count drops below 70% of the previous poll (a partial feed). Retries back off on 429 and 5xx responses and respect `Retry-After`. Repeated failures back off exponentially, up to 10 minutes.
- Tunables (50 m drift, 25 km/h, batch size 3, 3 h maximum trip) are constants at the top of `poller.py`.
