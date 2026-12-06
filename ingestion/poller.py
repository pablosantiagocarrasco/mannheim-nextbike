#!/usr/bin/env python3
"""
poller.py — continuous VRNnextbike GBFS v2 ingestion for Mannheim.

What it does, every 60 s (the feed's ttl):

1. Fetches free_bike_status.json and station_status.json (station_information
   and system_regions are refreshed every 15 min, or at once when an unknown
   station appears).
2. Assigns every station and bike a zone: mannheim / ludwigshafen /
   heidelberg / other (operator region_id first, nearest station for
   free-floating bikes; see gbfs_common.py).
3. Writes raw snapshots for the study area (Mannheim + Ludwigshafen +
   Heidelberg) to SQLite: station_snapshots, bike_snapshots.
4. Infers events from the difference between consecutive polls:
   * trip start  = a bike_id disappears from the feed (it was rented)
   * trip end    = a bike_id appears (it was returned)
   * GPS drift   = a parked bike "moves" < 50 m -> ignored
   * stockouts   = station at 0 bikes while installed and renting
   * van rebalancing is FLAGGED (batch departures/arrivals at one station,
     implied speed > 25 km/h), not removed.

bike_id rotation (important)
----------------------------
GBFS >= 2.1 requires feeds to give a bike a NEW random bike_id after every
rental, precisely to stop people reconstructing trips. VRNnextbike serves
GBFS 2.3 with opaque 32-char ids, so the default assumption here is that a
returned bike shows up under a new id. The poller therefore matches trips
in two ways and records which one it used (inferred_trips.match_method):

  same_id      the old id came back: exact match, confidence 1.0
  id_rotation  a new id appeared; matched to an open departure of the same
               vehicle type whose implied speed is plausible. This is a
               HEURISTIC: match_confidence = 1 / number of candidates.
  continuous_move  the id stayed in the feed but moved >= 50 m between
               polls (GPS correction, very short ride, or an operator move).

Station-level departures/arrivals (who left / who arrived where and when)
are exact either way; only the pairing into origin -> destination is
probabilistic under rotation. Run `python ingestion/check_live.py
--rotation-test 600` to measure rotation on the live feed yourself.

Usage
-----
    python ingestion/poller.py                 # run forever, 60 s cadence
    python ingestion/poller.py --once          # one poll (cron friendly)
    python ingestion/poller.py --db data/nextbike.db --archive-raw -v

Restart-safe: bike state, open trips and open stockouts live in the DB.
If the gap since the last poll exceeds --max-gap (default 5 min), the
poller re-baselines instead of inventing trips across the outage.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import signal
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from gbfs_common import (
    HOME_REGION_ID,
    STUDY_REGION_IDS,
    FeedError,
    GBFSClient,
    ZoneIndex,
    haversine_m,
    in_bbox,
)

log = logging.getLogger("poller")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "nextbike.db"
RAW_DIR = PROJECT_ROOT / "data" / "raw"

# --------------------------------------------------------------------------
# Tunables (all distances in metres, times in seconds)
# --------------------------------------------------------------------------
DRIFT_M = 50                 # moves below this are GPS jitter, not trips
SNAP_M = 150                 # confirmed moves below this re-anchor silently: live
                             # data shows free-floating fixes snapping onto a
                             # station 50-100 m away, which is not a ride
MIN_TRIP_S = 60              # a rotated-id match needs at least one poll gap
MAX_TRIP_S = 3 * 3600        # open departures older than this expire
MAX_SPEED_KMH = 25.0         # faster than this = van / implausible for a ride
TYPICAL_SPEED_KMH = 12.0     # used to rank rotation candidates
ROUND_TRIP_MAX_S = 15 * 60   # rent-and-return at the same spot (or cancel)
REBALANCE_BATCH_MIN = 3      # >= N bikes leave/arrive one station in one poll
PARTIAL_FEED_RATIO = 0.70    # skip a poll if bike count drops below 70 %
META_REFRESH_S = 15 * 60     # station_information / system_regions refresh
FEED_TTL_S = 60              # feed's advertised ttl; never poll faster
HOME_ZONE = STUDY_REGION_IDS[HOME_REGION_ID]
STUDY_ZONES = set(STUDY_REGION_IDS.values())

# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

-- Station master data (upserted from station_information).
CREATE TABLE IF NOT EXISTS stations (
    station_id         TEXT PRIMARY KEY,
    name               TEXT,
    short_name         TEXT,
    lat                REAL NOT NULL,
    lon                REAL NOT NULL,
    region_id          TEXT,
    zone               TEXT,          -- mannheim | ludwigshafen | heidelberg | other
    capacity           INTEGER,
    is_virtual_station INTEGER,
    in_mannheim_bbox   INTEGER,
    first_seen_ts      INTEGER,       -- epoch seconds UTC
    last_seen_ts       INTEGER
);

-- One row per processed poll (feed last_updated). Data-quality audit trail.
CREATE TABLE IF NOT EXISTS poll_log (
    poll_ts            INTEGER PRIMARY KEY,
    fetched_at         INTEGER NOT NULL,
    gbfs_version       TEXT,
    n_bikes_feed       INTEGER,
    n_bikes_study      INTEGER,
    n_stations_study   INTEGER,
    n_departures       INTEGER,
    n_arrivals         INTEGER,
    n_same_id_returns  INTEGER,       -- arrivals whose id we had seen before
    n_moves            INTEGER,
    n_trips_closed     INTEGER,
    baseline_reset     INTEGER DEFAULT 0,
    note               TEXT
);

-- Station status per poll, study area only.
CREATE TABLE IF NOT EXISTS station_snapshots (
    poll_ts             INTEGER NOT NULL,
    station_id          TEXT NOT NULL,
    num_bikes_available INTEGER,
    num_docks_available INTEGER,
    is_installed        INTEGER,
    is_renting          INTEGER,
    is_returning        INTEGER,
    last_reported       INTEGER,
    vehicle_types_json  TEXT,
    PRIMARY KEY (station_id, poll_ts)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ix_station_snapshots_ts ON station_snapshots (poll_ts);

-- Every bike per poll, study area only. Large: pruned after --retention-days.
CREATE TABLE IF NOT EXISTS bike_snapshots (
    poll_ts         INTEGER NOT NULL,
    bike_id         TEXT NOT NULL,
    lat             REAL,
    lon             REAL,
    station_id      TEXT,              -- NULL = free-floating
    vehicle_type_id TEXT,
    is_reserved     INTEGER,
    is_disabled     INTEGER,
    zone            TEXT,
    PRIMARY KEY (poll_ts, bike_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ix_bike_snapshots_bike ON bike_snapshots (bike_id, poll_ts);

-- Current state of every bike in the feed (whole VRN, so we can see bikes
-- leave Mannheim). anchor_* is the position drift is measured against.
CREATE TABLE IF NOT EXISTS bike_state (
    bike_id         TEXT PRIMARY KEY,
    vehicle_type_id TEXT,
    station_id      TEXT,
    lat             REAL,
    lon             REAL,
    anchor_lat      REAL,
    anchor_lon      REAL,
    zone            TEXT,
    is_disabled     INTEGER,
    is_reserved     INTEGER,
    first_seen_ts   INTEGER,
    last_seen_ts    INTEGER,
    anchored_since_ts INTEGER,       -- idle-time / ghost-bike analysis
    anchor_seen_ts  INTEGER,         -- last poll the bike was at its anchor
    pending_lat     REAL,            -- candidate new position (debounce)
    pending_lon     REAL,
    pending_since_ts INTEGER
);

-- Inferred trips. status:
--   open             departure seen, arrival not yet matched
--   closed           departure and arrival paired
--   arrival_only     a new id appeared and no departure could be paired
--   expired          open longer than MAX_TRIP_S, or cut by a poll gap
--   discarded_drift  same id came back < 50 m away (feed glitch / jitter)
CREATE TABLE IF NOT EXISTS inferred_trips (
    trip_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    status            TEXT NOT NULL,
    match_method      TEXT,            -- same_id | id_rotation | continuous_move
    match_confidence  REAL,
    n_candidates      INTEGER,
    vehicle_type_id   TEXT,
    start_bike_id     TEXT,
    start_ts          INTEGER,         -- last poll the bike was seen parked
    start_station_id  TEXT,
    start_lat         REAL,
    start_lon         REAL,
    start_zone        TEXT,
    end_bike_id       TEXT,
    end_ts            INTEGER,         -- first poll the bike was seen again
    end_station_id    TEXT,
    end_lat           REAL,
    end_lon           REAL,
    end_zone          TEXT,
    distance_m        REAL,            -- straight line, not route
    duration_s        INTEGER,         -- upper bound, +-1 poll
    speed_kmh         REAL,
    touches_mannheim  INTEGER,
    is_cross_border   INTEGER,         -- start_zone != end_zone
    is_round_trip     INTEGER,         -- ends < 50 m apart
    rebalance_suspect INTEGER DEFAULT 0,
    rebalance_reason  TEXT,
    updated_ts        INTEGER
);
CREATE INDEX IF NOT EXISTS ix_trips_status ON inferred_trips (status);
CREATE INDEX IF NOT EXISTS ix_trips_start ON inferred_trips (start_ts);
CREATE INDEX IF NOT EXISTS ix_trips_end ON inferred_trips (end_ts);
CREATE INDEX IF NOT EXISTS ix_trips_start_bike ON inferred_trips (start_bike_id);

-- Periods where a station had 0 bikes while installed and renting.
-- left_censored: already empty when observation started (true start earlier)
-- right_censored: observation stopped (outage) while still empty
CREATE TABLE IF NOT EXISTS stockout_events (
    event_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id      TEXT NOT NULL,
    zone            TEXT,
    start_ts        INTEGER NOT NULL,
    end_ts          INTEGER,
    duration_s      INTEGER,
    status          TEXT NOT NULL,     -- open | closed
    left_censored   INTEGER DEFAULT 0,
    right_censored  INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_stockouts_station ON stockout_events (station_id, start_ts);
CREATE INDEX IF NOT EXISTS ix_stockouts_status ON stockout_events (status);

CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

def b2i(v) -> int | None:
    return None if v is None else int(bool(v))


def iso(ts: int | None) -> str:
    if ts is None:
        return "-"
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")


def speed_kmh(dist_m: float, dur_s: float) -> float | None:
    return None if dur_s <= 0 else round(dist_m / dur_s * 3.6, 2)


@dataclass
class BikeState:
    bike_id: str
    vehicle_type_id: str | None
    station_id: str | None
    lat: float
    lon: float
    anchor_lat: float
    anchor_lon: float
    zone: str
    is_disabled: int
    is_reserved: int
    first_seen_ts: int
    last_seen_ts: int
    anchored_since_ts: int
    anchor_seen_ts: int
    pending_lat: float | None = None
    pending_lon: float | None = None
    pending_since_ts: int | None = None


# --------------------------------------------------------------------------
# Poller
# --------------------------------------------------------------------------

class Poller:
    def __init__(self, conn: sqlite3.Connection, client: GBFSClient, *, max_gap_s: int,
                 retention_days: int, archive_raw: bool, all_regions: bool):
        self.conn = conn
        self.client = client
        self.max_gap_s = max_gap_s
        self.retention_days = retention_days
        self.archive_raw = archive_raw
        self.all_regions = all_regions
        self.zones: ZoneIndex | None = None
        self.station_info: dict[str, dict] = {}
        self._meta_at = 0.0
        self._last_prune = 0.0
        self.state: dict[str, BikeState] = self._load_state()
        self.last_poll_ts: int | None = self._get_meta_int("last_poll_ts")
        self.last_bike_count: int | None = self._get_meta_int("last_bike_count")

    # ---- persistence helpers -------------------------------------------
    def _get_meta_int(self, key: str) -> int | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return int(row[0]) if row else None

    def _set_meta(self, key: str, value) -> None:
        self.conn.execute("INSERT INTO meta(key,value) VALUES(?,?) "
                          "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    def _load_state(self) -> dict[str, BikeState]:
        rows = self.conn.execute("SELECT * FROM bike_state").fetchall()
        return {r["bike_id"]: BikeState(**dict(r)) for r in rows}

    def _in_scope(self, zone: str) -> bool:
        return self.all_regions or zone in STUDY_ZONES

    # ---- metadata --------------------------------------------------------
    def refresh_meta(self, force: bool = False) -> None:
        if not force and self.zones and time.time() - self._meta_at < META_REFRESH_S:
            return
        si = self.client.get("station_information")
        try:
            sr = self.client.get("system_regions")
        except FeedError as exc:
            log.warning("system_regions unavailable (%s); zone names fall back to ids", exc)
            sr = None
        self.zones = ZoneIndex.build(si, sr)
        self.station_info = {s["station_id"]: s for s in si["data"]["stations"]}
        now = int(time.time())
        rows = []
        for s in si["data"]["stations"]:
            region = str(s.get("region_id") or "")
            rows.append((
                s["station_id"], s.get("name"), s.get("short_name"), s["lat"], s["lon"], region,
                ZoneIndex.zone_for_region(region), s.get("capacity"), b2i(s.get("is_virtual_station")),
                int(in_bbox(s["lat"], s["lon"])), now, now,
            ))
        with self.conn:
            self.conn.executemany("""
                INSERT INTO stations (station_id,name,short_name,lat,lon,region_id,zone,capacity,
                                      is_virtual_station,in_mannheim_bbox,first_seen_ts,last_seen_ts)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(station_id) DO UPDATE SET
                    name=excluded.name, short_name=excluded.short_name, lat=excluded.lat,
                    lon=excluded.lon, region_id=excluded.region_id, zone=excluded.zone,
                    capacity=excluded.capacity, is_virtual_station=excluded.is_virtual_station,
                    in_mannheim_bbox=excluded.in_mannheim_bbox, last_seen_ts=excluded.last_seen_ts
            """, rows)
        self._meta_at = time.time()
        n_home = sum(1 for r in rows if r[6] == HOME_ZONE)
        log.info("Station metadata refreshed: %d stations (%d in Mannheim)", len(rows), n_home)

    # ---- one poll -----------------------------------------------------------
    def poll(self) -> bool:
        """Fetch, store and infer. Returns True if a new snapshot was processed."""
        self.refresh_meta()
        fb = self.client.get("free_bike_status")
        ss = self.client.get("station_status")
        poll_ts = int(fb.get("last_updated") or time.time())
        fetched_at = int(time.time())

        if self.last_poll_ts is not None and poll_ts <= self.last_poll_ts:
            log.debug("Feed not refreshed yet (last_updated=%s); skipping", poll_ts)
            return False

        bikes = fb["data"].get("bikes", [])
        if not bikes:
            log.warning("free_bike_status returned 0 bikes; skipping poll")
            return False
        if self.last_bike_count and len(bikes) < PARTIAL_FEED_RATIO * self.last_bike_count:
            # A half-empty feed would look like hundreds of simultaneous
            # rentals. Skip it; if the drop is real it will persist and the
            # max-gap logic re-baselines.
            log.warning("Partial feed? %d bikes vs %d last poll; skipping",
                        len(bikes), self.last_bike_count)
            return False

        unknown = {b.get("station_id") for b in bikes if b.get("station_id")} - set(self.station_info)
        if unknown:
            log.info("%d unknown station ids; refreshing station metadata", len(unknown))
            self.refresh_meta(force=True)

        if self.archive_raw:
            self._archive(poll_ts, {"free_bike_status": fb, "station_status": ss})

        gap = None if self.last_poll_ts is None else poll_ts - self.last_poll_ts
        baseline = gap is None or gap > self.max_gap_s or not self.state

        with self.conn:  # one transaction per poll
            if baseline:
                stats = self._rebaseline(poll_ts, bikes, gap)
            else:
                stats = self._diff_and_infer(poll_ts, bikes)
            n_bikes_study = self._write_bike_snapshots(poll_ts, bikes)
            n_stations_study = self._write_station_snapshots(poll_ts, ss, baseline=baseline, gap=gap)
            self._expire_open_trips(poll_ts)
            self.conn.execute("""
                INSERT OR REPLACE INTO poll_log (poll_ts,fetched_at,gbfs_version,n_bikes_feed,
                    n_bikes_study,n_stations_study,n_departures,n_arrivals,n_same_id_returns,
                    n_moves,n_trips_closed,baseline_reset,note)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (poll_ts, fetched_at, self.client.version, len(bikes), n_bikes_study,
                 n_stations_study, stats["departures"], stats["arrivals"], stats["same_id"],
                 stats["moves"], stats["closed"], int(baseline), stats.get("note")))
            self._persist_state()
            self._set_meta("last_poll_ts", poll_ts)
            self._set_meta("last_bike_count", len(bikes))

        self.last_poll_ts = poll_ts
        self.last_bike_count = len(bikes)
        log.info("poll %s | bikes %d (study %d) | dep %d arr %d (same-id %d) moves %d closed %d%s",
                 iso(poll_ts), len(bikes), n_bikes_study, stats["departures"], stats["arrivals"],
                 stats["same_id"], stats["moves"], stats["closed"],
                 " | BASELINE" if baseline else "")
        self._maybe_prune(poll_ts)
        return True

    # ---- inference -------------------------------------------------------------
    def _bike_from_feed(self, b: dict, poll_ts: int) -> BikeState:
        lat, lon = float(b["lat"]), float(b["lon"])
        return BikeState(
            bike_id=b["bike_id"], vehicle_type_id=b.get("vehicle_type_id"),
            station_id=b.get("station_id") or None, lat=lat, lon=lon,
            anchor_lat=lat, anchor_lon=lon, zone=self.zones.zone_for_bike(b),
            is_disabled=b2i(b.get("is_disabled")) or 0, is_reserved=b2i(b.get("is_reserved")) or 0,
            first_seen_ts=poll_ts, last_seen_ts=poll_ts, anchored_since_ts=poll_ts,
            anchor_seen_ts=poll_ts,
        )

    def _rebaseline(self, poll_ts: int, bikes: list[dict], gap: int | None) -> dict:
        """Start fresh: no trips can be inferred across an outage."""
        note = "first poll" if gap is None else f"gap {gap}s > max {self.max_gap_s}s"
        log.warning("Re-baselining bike state (%s)", note)
        n_exp = self.conn.execute(
            "UPDATE inferred_trips SET status='expired', updated_ts=? WHERE status='open'",
            (poll_ts,)).rowcount
        if n_exp:
            log.info("Expired %d open trips because of the gap", n_exp)
        self.state = {b["bike_id"]: self._bike_from_feed(b, poll_ts) for b in bikes}
        return {"departures": 0, "arrivals": 0, "same_id": 0, "moves": 0, "closed": 0, "note": note}

    def _diff_and_infer(self, poll_ts: int, bikes: list[dict]) -> dict:
        current = {b["bike_id"]: b for b in bikes}
        prev_ids, cur_ids = set(self.state), set(current)
        departed = prev_ids - cur_ids
        arrived = cur_ids - prev_ids
        stats = {"departures": len(departed), "arrivals": len(arrived), "same_id": 0,
                 "moves": 0, "closed": 0}

        # 1) Departures -> open trips. Flag batches (van pick-ups).
        dep_by_station: dict[str, int] = {}
        for bid in departed:
            sid = self.state[bid].station_id
            if sid:
                dep_by_station[sid] = dep_by_station.get(sid, 0) + 1
        for bid in departed:
            s = self.state.pop(bid)
            batch = dep_by_station.get(s.station_id or "", 0)
            reb = batch >= REBALANCE_BATCH_MIN
            self.conn.execute("""
                INSERT INTO inferred_trips (status,vehicle_type_id,start_bike_id,start_ts,
                    start_station_id,start_lat,start_lon,start_zone,rebalance_suspect,
                    rebalance_reason,updated_ts)
                VALUES ('open',?,?,?,?,?,?,?,?,?,?)""",
                (s.vehicle_type_id, bid, s.anchor_seen_ts, s.station_id, s.anchor_lat, s.anchor_lon,
                 s.zone, int(reb), f"batch_departure:{batch}" if reb else None, poll_ts))

        # 2) Bikes present in both polls: drift vs. real move.
        #    Observed live: a docked bike's position can flip to a GPS fix
        #    ~170 m away (station_id -> null) for one poll and flip back.
        #    So a move >= DRIFT_M is only accepted once the new position has
        #    held for two consecutive polls (debounce); otherwise it is noise.
        for bid in prev_ids & cur_ids:
            s, b = self.state[bid], current[bid]
            lat, lon = float(b["lat"]), float(b["lon"])
            d = haversine_m(s.anchor_lat, s.anchor_lon, lat, lon)
            if d < DRIFT_M:
                # GPS jitter, or a flicker that came back. Keep the anchor so
                # slow creep is still measured against the original spot.
                s.anchor_seen_ts = poll_ts
                s.pending_lat = s.pending_lon = s.pending_since_ts = None
                # keep the station through a station_id -> null flicker
                s.station_id = b.get("station_id") or s.station_id
            elif (s.pending_lat is not None
                  and haversine_m(s.pending_lat, s.pending_lon, lat, lon) < DRIFT_M):
                # New position confirmed -> real relocation (or a snap).
                end_zone = self.zones.zone_for_bike(b)
                start_ts, end_ts = s.anchor_seen_ts, s.pending_since_ts
                spd = speed_kmh(d, end_ts - start_ts)
                reb = spd is not None and spd > MAX_SPEED_KMH
                if d >= SNAP_M:
                    stats["moves"] += 1
                    stats["closed"] += 1
                    self._insert_closed_trip(
                    method="continuous_move", conf=1.0, n_cand=1, vt=s.vehicle_type_id,
                    start=(bid, start_ts, s.station_id, s.anchor_lat, s.anchor_lon, s.zone),
                    end=(bid, end_ts, b.get("station_id"), lat, lon, end_zone),
                    poll_ts=poll_ts, rebalance=("high_speed" if reb else None))
                s.anchor_lat, s.anchor_lon, s.zone = lat, lon, end_zone
                s.anchored_since_ts = end_ts
                s.anchor_seen_ts = poll_ts
                s.pending_lat = s.pending_lon = s.pending_since_ts = None
                s.station_id = b.get("station_id") or None
            else:
                # First sighting of a new position: wait one more poll.
                s.pending_lat, s.pending_lon, s.pending_since_ts = lat, lon, poll_ts
            s.lat, s.lon = lat, lon
            s.is_disabled = b2i(b.get("is_disabled")) or 0
            s.is_reserved = b2i(b.get("is_reserved")) or 0
            s.last_seen_ts = poll_ts

        # 3) Arrivals -> close open trips.
        arr_by_station: dict[str, int] = {}
        for bid in arrived:
            sid = current[bid].get("station_id")
            if sid:
                arr_by_station[sid] = arr_by_station.get(sid, 0) + 1

        open_trips = [dict(r) for r in self.conn.execute(
            "SELECT * FROM inferred_trips WHERE status='open'").fetchall()]
        open_by_bike = {t["start_bike_id"]: t for t in open_trips}
        used: set[int] = set()

        for bid in sorted(arrived):
            b = current[bid]
            ns = self._bike_from_feed(b, poll_ts)
            self.state[bid] = ns
            batch = arr_by_station.get(ns.station_id or "", 0)
            batch_reason = f"batch_arrival:{batch}" if batch >= REBALANCE_BATCH_MIN else None
            end = (bid, poll_ts, ns.station_id, ns.lat, ns.lon, ns.zone)

            # 3a) Same id came back -> exact match.
            t = open_by_bike.get(bid)
            if t is not None and t["trip_id"] not in used:
                used.add(t["trip_id"])
                stats["same_id"] += 1
                d = haversine_m(t["start_lat"], t["start_lon"], ns.lat, ns.lon)
                if d < DRIFT_M:
                    # Vanished and came back at the same spot without an id
                    # change: a feed hiccup or a cancelled rental. Not a trip.
                    self.conn.execute(
                        "UPDATE inferred_trips SET status='discarded_drift', end_bike_id=?, end_ts=?, "
                        "distance_m=?, updated_ts=? WHERE trip_id=?",
                        (bid, poll_ts, round(d, 1), poll_ts, t["trip_id"]))
                else:
                    self._close_trip(t, end, "same_id", 1.0, 1, poll_ts, batch_reason)
                    stats["closed"] += 1
                continue

            # 3b) New id -> rotation matching against open departures.
            cands = []
            for t in open_trips:
                if t["trip_id"] in used or t["vehicle_type_id"] != ns.vehicle_type_id:
                    continue
                dur = poll_ts - t["start_ts"]
                if dur < MIN_TRIP_S or dur > MAX_TRIP_S:
                    continue
                d = haversine_m(t["start_lat"], t["start_lon"], ns.lat, ns.lon)
                if d < DRIFT_M:
                    # Same place: rent-and-return / cancelled rental. Only
                    # plausible if short, and ranked as if speed were 0 so a
                    # real A->B candidate wins at busy stations.
                    if dur <= ROUND_TRIP_MAX_S:
                        cands.append((TYPICAL_SPEED_KMH, t))
                    continue
                spd = d / dur * 3.6
                if spd > MAX_SPEED_KMH:
                    continue
                cands.append((abs(spd - TYPICAL_SPEED_KMH), t))
            if cands:
                cands.sort(key=lambda c: c[0])
                best = cands[0][1]
                used.add(best["trip_id"])
                self._close_trip(best, end, "id_rotation", round(1.0 / len(cands), 3),
                                 len(cands), poll_ts, batch_reason)
                stats["closed"] += 1
            else:
                self.conn.execute("""
                    INSERT INTO inferred_trips (status,vehicle_type_id,end_bike_id,end_ts,
                        end_station_id,end_lat,end_lon,end_zone,touches_mannheim,
                        rebalance_suspect,rebalance_reason,updated_ts)
                    VALUES ('arrival_only',?,?,?,?,?,?,?,?,?,?,?)""",
                    (ns.vehicle_type_id, bid, poll_ts, ns.station_id, ns.lat, ns.lon, ns.zone,
                     int(ns.zone == HOME_ZONE), int(bool(batch_reason)), batch_reason, poll_ts))
        return stats

    def _close_trip(self, t: dict, end: tuple, method: str, conf: float, n_cand: int,
                    poll_ts: int, batch_reason: str | None) -> None:
        end_bid, end_ts, end_sid, end_lat, end_lon, end_zone = end
        d = haversine_m(t["start_lat"], t["start_lon"], end_lat, end_lon)
        dur = end_ts - t["start_ts"]
        spd = speed_kmh(d, dur)
        reasons = [r for r in (t.get("rebalance_reason"), batch_reason,
                               "high_speed" if spd and spd > MAX_SPEED_KMH else None) if r]
        self.conn.execute("""
            UPDATE inferred_trips SET status='closed', match_method=?, match_confidence=?,
                n_candidates=?, end_bike_id=?, end_ts=?, end_station_id=?, end_lat=?, end_lon=?,
                end_zone=?, distance_m=?, duration_s=?, speed_kmh=?, touches_mannheim=?,
                is_cross_border=?, is_round_trip=?, rebalance_suspect=?, rebalance_reason=?,
                updated_ts=?
            WHERE trip_id=?""",
            (method, conf, n_cand, end_bid, end_ts, end_sid, end_lat, end_lon, end_zone,
             round(d, 1), dur, spd, int(HOME_ZONE in (t["start_zone"], end_zone)),
             int(t["start_zone"] != end_zone), int(d < DRIFT_M), int(bool(reasons)),
             ",".join(reasons) or None, poll_ts, t["trip_id"]))

    def _insert_closed_trip(self, *, method, conf, n_cand, vt, start, end, poll_ts, rebalance):
        s_bid, s_ts, s_sid, s_lat, s_lon, s_zone = start
        e_bid, e_ts, e_sid, e_lat, e_lon, e_zone = end
        d = haversine_m(s_lat, s_lon, e_lat, e_lon)
        dur = e_ts - s_ts
        self.conn.execute("""
            INSERT INTO inferred_trips (status,match_method,match_confidence,n_candidates,
                vehicle_type_id,start_bike_id,start_ts,start_station_id,start_lat,start_lon,
                start_zone,end_bike_id,end_ts,end_station_id,end_lat,end_lon,end_zone,distance_m,
                duration_s,speed_kmh,touches_mannheim,is_cross_border,is_round_trip,
                rebalance_suspect,rebalance_reason,updated_ts)
            VALUES ('closed',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?,?)""",
            (method, conf, n_cand, vt, s_bid, s_ts, s_sid, s_lat, s_lon, s_zone, e_bid, e_ts,
             e_sid, e_lat, e_lon, e_zone, round(d, 1), dur, speed_kmh(d, dur),
             int(HOME_ZONE in (s_zone, e_zone)), int(s_zone != e_zone),
             int(bool(rebalance)), rebalance, poll_ts))

    def _expire_open_trips(self, poll_ts: int) -> None:
        n = self.conn.execute(
            "UPDATE inferred_trips SET status='expired', updated_ts=? "
            "WHERE status='open' AND start_ts < ?", (poll_ts, poll_ts - MAX_TRIP_S)).rowcount
        if n:
            log.info("Expired %d open trips older than %ds", n, MAX_TRIP_S)

    # ---- snapshots -----------------------------------------------------------
    def _write_bike_snapshots(self, poll_ts: int, bikes: list[dict]) -> int:
        rows = []
        for b in bikes:
            s = self.state.get(b["bike_id"])
            zone = s.zone if s else self.zones.zone_for_bike(b)
            if not self._in_scope(zone):
                continue
            rows.append((poll_ts, b["bike_id"], b["lat"], b["lon"], b.get("station_id") or None,
                         b.get("vehicle_type_id"), b2i(b.get("is_reserved")),
                         b2i(b.get("is_disabled")), zone))
        self.conn.executemany(
            "INSERT OR IGNORE INTO bike_snapshots VALUES (?,?,?,?,?,?,?,?,?)", rows)
        return len(rows)

    def _write_station_snapshots(self, poll_ts: int, ss: dict, *, baseline: bool,
                                 gap: int | None) -> int:
        open_events = {r["station_id"]: r["event_id"] for r in self.conn.execute(
            "SELECT station_id, event_id FROM stockout_events WHERE status='open'")}

        if baseline and open_events and gap is not None:
            # Outage: we do not know what happened while blind.
            last = poll_ts - gap
            self.conn.execute(
                "UPDATE stockout_events SET status='closed', end_ts=?, duration_s=?-start_ts, "
                "right_censored=1 WHERE status='open'", (last, last))
            open_events = {}

        rows, n = [], 0
        for st in ss["data"].get("stations", []):
            sid = st["station_id"]
            info = self.station_info.get(sid, {})
            zone = ZoneIndex.zone_for_region(str(info.get("region_id") or ""))
            if not self._in_scope(zone):
                continue
            n += 1
            nba = st.get("num_bikes_available")
            rows.append((poll_ts, sid, nba, st.get("num_docks_available"),
                         b2i(st.get("is_installed")), b2i(st.get("is_renting")),
                         b2i(st.get("is_returning")), st.get("last_reported"),
                         json.dumps(st.get("vehicle_types_available"), separators=(",", ":"))
                         if st.get("vehicle_types_available") is not None else None))

            # Stockout = installed, renting, and 0 bikes. A station that is
            # switched off (is_renting=false) is an outage, not unmet demand.
            empty = nba == 0 and st.get("is_installed", True) and st.get("is_renting", True)
            if empty and sid not in open_events:
                self.conn.execute(
                    "INSERT INTO stockout_events (station_id,zone,start_ts,status,left_censored) "
                    "VALUES (?,?,?,'open',?)", (sid, zone, poll_ts, int(baseline)))
            elif not empty and sid in open_events:
                self.conn.execute(
                    "UPDATE stockout_events SET status='closed', end_ts=?, duration_s=?-start_ts "
                    "WHERE event_id=?", (poll_ts, poll_ts, open_events[sid]))
        self.conn.executemany(
            "INSERT OR IGNORE INTO station_snapshots VALUES (?,?,?,?,?,?,?,?,?)", rows)
        return n

    def _persist_state(self) -> None:
        self.conn.execute("DELETE FROM bike_state")
        self.conn.executemany(
            "INSERT INTO bike_state VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [(s.bike_id, s.vehicle_type_id, s.station_id, s.lat, s.lon, s.anchor_lat, s.anchor_lon,
              s.zone, s.is_disabled, s.is_reserved, s.first_seen_ts, s.last_seen_ts,
              s.anchored_since_ts, s.anchor_seen_ts, s.pending_lat, s.pending_lon,
              s.pending_since_ts) for s in self.state.values()])

    # ---- housekeeping -------------------------------------------------------
    def _archive(self, poll_ts: int, feeds: dict) -> None:
        day = datetime.fromtimestamp(poll_ts, tz=timezone.utc)
        out = RAW_DIR / day.strftime("%Y-%m-%d")
        out.mkdir(parents=True, exist_ok=True)
        with gzip.open(out / f"{poll_ts}.json.gz", "wt", encoding="utf-8") as fh:
            json.dump(feeds, fh, separators=(",", ":"))

    def _maybe_prune(self, poll_ts: int) -> None:
        if self.retention_days <= 0 or time.time() - self._last_prune < 3600:
            return
        cutoff = poll_ts - self.retention_days * 86400
        with self.conn:
            n = self.conn.execute("DELETE FROM bike_snapshots WHERE poll_ts < ?", (cutoff,)).rowcount
        self._last_prune = time.time()
        if n:
            log.info("Pruned %d bike_snapshots older than %d days", n, self.retention_days)


# --------------------------------------------------------------------------
# Main loop
# --------------------------------------------------------------------------

_stop = False


def _handle_signal(signum, _frame):
    global _stop
    log.info("Signal %s received; stopping after the current poll", signum)
    _stop = True


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="VRNnextbike GBFS poller (Mannheim)")
    ap.add_argument("--db", type=Path, default=DEFAULT_DB, help=f"SQLite path (default {DEFAULT_DB})")
    ap.add_argument("--interval", type=int, default=60, help="seconds between polls (min = feed ttl)")
    ap.add_argument("--once", action="store_true", help="run a single poll and exit")
    ap.add_argument("--max-gap", type=int, default=300,
                    help="re-baseline if more than this many seconds passed since the last poll")
    ap.add_argument("--retention-days", type=int, default=14,
                    help="days of bike_snapshots to keep (0 = forever)")
    ap.add_argument("--archive-raw", action="store_true",
                    help="also save gzipped raw feed JSON under data/raw/ (~60 MB/day)")
    ap.add_argument("--all-regions", action="store_true",
                    help="store snapshots for the whole VRN, not just MA/LU/HD")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    conn = connect(args.db)
    client = GBFSClient()
    poller = Poller(conn, client, max_gap_s=args.max_gap, retention_days=args.retention_days,
                    archive_raw=args.archive_raw, all_regions=args.all_regions)
    log.info("DB: %s | %d bikes in saved state | last poll %s",
             args.db, len(poller.state), iso(poller.last_poll_ts))

    failures = 0
    while not _stop:
        started = time.monotonic()
        try:
            poller.poll()
            failures = 0
        except FeedError as exc:
            failures += 1
            log.error("Feed error (%d in a row): %s", failures, exc)
        except sqlite3.Error:
            log.exception("SQLite error; aborting")
            return 2
        if args.once:
            return 0 if failures == 0 else 1

        # Respect the feed's ttl, and back off exponentially on repeated
        # failures (60 s, 120 s, 240 s ... capped at 10 min).
        interval = max(args.interval, FEED_TTL_S)
        if failures:
            interval = min(interval * 2 ** (failures - 1), 600)
        sleep_for = max(1.0, interval - (time.monotonic() - started))
        end = time.monotonic() + sleep_for
        while not _stop and time.monotonic() < end:
            time.sleep(min(1.0, end - time.monotonic()))
    conn.close()
    log.info("Stopped cleanly")
    return 0


if __name__ == "__main__":
    sys.exit(main())
