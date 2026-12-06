#!/usr/bin/env python3
"""
poll_batch.py — one ~14-minute collection batch for GitHub Actions.

Each invocation:
  1. loads the previous batch's state (bike positions, station counts, open
     stockouts) from --state, so diffs continue across runs;
  2. polls the VRNnextbike GBFS v2 feeds every 60 s until --duration is up,
     skipping polls whose `last_updated` was already seen;
  3. keeps only the study area: Mannheim, plus Ludwigshafen and Heidelberg so
     cross-Rhine / cross-border flows stay visible (zone field on each row);
  4. writes ONE new, immutable file:
         <out>/data/YYYY/MM/DD/HHMMSSZ_<run>.jsonl.gz
     and saves the new state.

Why one file per batch instead of appending to a daily file: git cannot
delta-compress gzip, so rewriting a daily .gz 96 times a day would store 96
near-copies in history. New immutable files keep the repo growing only by
the real data volume (~1 MB/day).

Delta compression: a batch contains a station keyframe (first poll), a bike
keyframe only once per UTC day (or after a re-baseline), and otherwise only
changes. Every row is a flat JSON object with a `type`:

  batch         run metadata
  poll          one per processed feed snapshot (coverage / gap analysis)
  station_meta  station master data (first batch of the day, or on change)
  station_key   full station status at the first poll of the batch
  station       station status change (bikes/docks/renting/installed/returning)
  stockout      a CLOSED 0-bike spell (start_ts, end_ts, duration_s, censoring)
  bike_key      every study-area bike (daily keyframe; since_ts = parked since)
  dep           a bike_id vanished from the feed (rental, or operator pickup)
  arr           a new bike_id appeared (return, or operator drop-off)
  enter/leave   a known bike moved into/out of the study area without vanishing
  mov           a known bike moved >= 150 m and stayed there 2 polls (debounced)
  snap          same, but 50-150 m: position re-assigned (e.g. onto a station), not a ride
  flag          is_disabled / is_reserved changed for a bike

bike_id: VRNnextbike (GBFS 2.3) rotates ids after every rental, so ids are
anonymous already. They are stored as a 12-hex BLAKE2b hash to save space
(--raw-ids keeps them verbatim). Trip pairing happens offline in
analysis/build_duckdb.py, so the raw events stay re-processable.

Usage:
    python collector/poll_batch.py --duration 810 --out out --state state/state.json.gz
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion"))
from gbfs_common import (  # noqa: E402
    STUDY_REGION_IDS,
    FeedError,
    GBFSClient,
    ZoneIndex,
    haversine_m,
)

log = logging.getLogger("poll_batch")

POLL_EVERY_S = 60
DUP_RECHECK_S = 20            # feed not refreshed yet -> look again soon
DRIFT_M = 50                  # below this a "move" is GPS jitter
SNAP_M = 150                  # confirmed moves shorter than this are re-positioning
                              # (seen live: free-floating fix snapped onto a nearby
                              # station 50-100 m away), emitted as type "snap"
MAX_GAP_S = 3 * 3600          # longer gap since last state -> re-baseline
PARTIAL_FEED_RATIO = 0.70     # skip snapshot if bike count collapses
META_REFRESH_S = 15 * 60
STUDY_ZONES = set(STUDY_REGION_IDS.values())
STATE_VERSION = 1

_stop = False


def _on_signal(signum, _frame):
    global _stop
    log.warning("signal %s: finishing batch early", signum)
    _stop = True


def utc(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)


class Batch:
    def __init__(self, client: GBFSClient, state: dict | None, run_id: str, raw_ids: bool):
        self.client = client
        self.run_id = run_id
        self.raw_ids = raw_ids
        self.rows: list[dict] = []
        self.zones: ZoneIndex | None = None
        self.station_info: dict[str, dict] = {}
        self._meta_at = 0.0
        self.first_poll_in_batch = True

        s = state if state and state.get("v") == STATE_VERSION else {}
        self.last_poll_ts: int | None = s.get("last_poll_ts")
        self.last_bike_count: int | None = s.get("last_bike_count")
        self.bikes: dict[str, dict] = s.get("bikes", {})          # hid -> bike state (study area)
        self.prev_all: set[str] = set(s.get("prev_all", []))      # every hid in the last feed
        self.stations: dict[str, list] = s.get("stations", {})    # sid -> [bikes,docks,rent,inst,ret]
        self.stockouts: dict[str, dict] = s.get("stockouts", {})  # sid -> open spell
        self.meta_hash: str | None = s.get("meta_hash")
        self.bike_key_day: str | None = s.get("bike_key_day")

    # ---- helpers ----------------------------------------------------------
    def hid(self, bike_id: str) -> str:
        if self.raw_ids:
            return bike_id
        return hashlib.blake2b(bike_id.encode(), digest_size=6).hexdigest()

    def emit(self, **row) -> None:
        self.rows.append({k: v for k, v in row.items() if v is not None})

    def state(self) -> dict:
        return {"v": STATE_VERSION, "last_poll_ts": self.last_poll_ts,
                "last_bike_count": self.last_bike_count, "bikes": self.bikes,
                "prev_all": sorted(self.prev_all), "stations": self.stations,
                "stockouts": self.stockouts, "meta_hash": self.meta_hash,
                "bike_key_day": self.bike_key_day}

    # ---- metadata ---------------------------------------------------------
    def refresh_meta(self, poll_ts: int, force: bool = False) -> None:
        if not force and self.zones and time.time() - self._meta_at < META_REFRESH_S:
            return
        si = self.client.get("station_information")
        try:
            sr = self.client.get("system_regions")
        except FeedError:
            sr = None
        self.zones = ZoneIndex.build(si, sr)
        self.station_info = {s["station_id"]: s for s in si["data"]["stations"]}
        self._meta_at = time.time()

        study = []
        for s in si["data"]["stations"]:
            region = str(s.get("region_id") or "")
            zone = ZoneIndex.zone_for_region(region)
            if zone in STUDY_ZONES:
                study.append((s["station_id"], s.get("name"), s["lat"], s["lon"], region, zone,
                              s.get("capacity"), bool(s.get("is_virtual_station"))))
        study.sort()
        h = hashlib.sha1(json.dumps(study).encode()).hexdigest()[:16]
        day = utc(poll_ts).strftime("%Y-%m-%d")
        if h != self.meta_hash or self.bike_key_day != day:
            for sid, name, lat, lon, region, zone, cap, virt in study:
                self.emit(type="station_meta", ts=poll_ts, station=sid, name=name, lat=lat,
                          lon=lon, region=region, zone=zone, capacity=cap, virtual=virt)
            self.meta_hash = h

    def station_zone(self, sid: str | None) -> str:
        info = self.station_info.get(sid or "", {})
        return ZoneIndex.zone_for_region(str(info.get("region_id") or ""))

    # ---- one poll ---------------------------------------------------------
    def poll(self) -> str:
        """Returns 'ok', 'dup' (feed not refreshed) or 'skip' (bad snapshot)."""
        fb = self.client.get("free_bike_status")
        poll_ts = int(fb.get("last_updated") or time.time())
        if self.last_poll_ts is not None and poll_ts <= self.last_poll_ts:
            return "dup"
        bikes = fb["data"].get("bikes") or []
        if not bikes or (self.last_bike_count and len(bikes) < PARTIAL_FEED_RATIO * self.last_bike_count):
            log.warning("suspicious snapshot: %d bikes (last %s); skipping", len(bikes), self.last_bike_count)
            return "skip"
        ss = self.client.get("station_status")

        self.refresh_meta(poll_ts)
        unknown = {b.get("station_id") for b in bikes if b.get("station_id")} - set(self.station_info)
        if unknown:
            self.refresh_meta(poll_ts, force=True)

        gap = None if self.last_poll_ts is None else poll_ts - self.last_poll_ts
        baseline = gap is None or gap > MAX_GAP_S

        n_dep, n_arr = self._bikes(poll_ts, bikes, baseline)
        n_study = len(self.bikes)
        self._stations(poll_ts, ss, gap, baseline)

        day = utc(poll_ts).strftime("%Y-%m-%d")
        if baseline or self.bike_key_day != day:
            for h, b in self.bikes.items():
                self.emit(type="bike_key", ts=poll_ts, bike=h, lat=b["lat"], lon=b["lon"],
                          station=b["sid"], vtype=b["vt"], zone=b["zone"],
                          disabled=b["dis"], reserved=b["res"], since_ts=b["since"])
            self.bike_key_day = day

        self.emit(type="poll", ts=poll_ts, fetched_at=int(time.time()), gap_s=gap,
                  baseline=baseline, feed_bikes=len(bikes), study_bikes=n_study,
                  dep=n_dep, arr=n_arr, gbfs=self.client.version)
        self.last_poll_ts = poll_ts
        self.last_bike_count = len(bikes)
        self.first_poll_in_batch = False
        log.info("%s gap=%s bikes=%d study=%d dep=%d arr=%d%s", utc(poll_ts).strftime("%H:%M:%S"),
                 gap, len(bikes), n_study, n_dep, n_arr, " BASELINE" if baseline else "")
        return "ok"

    def _bikes(self, poll_ts: int, feed: list[dict], baseline: bool) -> tuple[int, int]:
        cur_all: dict[str, dict] = {}
        cur_study: dict[str, tuple[dict, str]] = {}
        for b in feed:
            h = self.hid(b["bike_id"])
            cur_all[h] = b
            zone = self.zones.zone_for_bike(b)
            if zone in STUDY_ZONES:
                cur_study[h] = (b, zone)

        def new_state(b: dict, zone: str) -> dict:
            return {"lat": b["lat"], "lon": b["lon"], "sid": b.get("station_id") or None,
                    "vt": b.get("vehicle_type_id"), "zone": zone,
                    "alat": b["lat"], "alon": b["lon"], "aseen": poll_ts, "since": poll_ts,
                    "plat": None, "plon": None, "pts": None,
                    "dis": bool(b.get("is_disabled")), "res": bool(b.get("is_reserved"))}

        if baseline:
            self.bikes = {h: new_state(b, z) for h, (b, z) in cur_study.items()}
            self.prev_all = set(cur_all)
            return 0, 0

        departed = [h for h in self.bikes if h not in cur_all]
        left = [h for h in self.bikes if h in cur_all and h not in cur_study]
        arrived = [h for h in cur_study if h not in self.bikes]

        # Batch sizes per station: >= 3 at once is a rebalancing-van signature.
        dep_n: dict[str, int] = {}
        for h in departed:
            sid = self.bikes[h]["sid"]
            if sid:
                dep_n[sid] = dep_n.get(sid, 0) + 1
        arr_n: dict[str, int] = {}
        for h in arrived:
            sid = cur_study[h][0].get("station_id")
            if sid:
                arr_n[sid] = arr_n.get(sid, 0) + 1

        for h in departed:
            s = self.bikes.pop(h)
            self.emit(type="dep", ts=poll_ts, prev_ts=s["aseen"], bike=h, station=s["sid"],
                      lat=s["alat"], lon=s["alon"], vtype=s["vt"], zone=s["zone"],
                      batch=dep_n.get(s["sid"] or "", 1), since_ts=s["since"])
        for h in left:
            s = self.bikes.pop(h)
            b = cur_all[h]
            self.emit(type="leave", ts=poll_ts, prev_ts=s["aseen"], bike=h, from_station=s["sid"],
                      from_lat=s["alat"], from_lon=s["alon"], from_zone=s["zone"],
                      station=b.get("station_id"), lat=b["lat"], lon=b["lon"], vtype=s["vt"],
                      dist_m=round(haversine_m(s["alat"], s["alon"], b["lat"], b["lon"]), 1))

        # Present in both: jitter vs. debounced real move, plus flag changes.
        for h, s in self.bikes.items():
            b, zone = cur_study[h]
            lat, lon = b["lat"], b["lon"]
            d = haversine_m(s["alat"], s["alon"], lat, lon)
            if d < DRIFT_M:
                s["aseen"] = poll_ts
                s["plat"] = s["plon"] = s["pts"] = None
                s["sid"] = b.get("station_id") or s["sid"]   # survive station_id -> null flicker
            elif s["plat"] is not None and haversine_m(s["plat"], s["plon"], lat, lon) < DRIFT_M:
                self.emit(type="mov" if d >= SNAP_M else "snap", ts=s["pts"], prev_ts=s["aseen"], bike=h,
                          from_station=s["sid"], from_lat=s["alat"], from_lon=s["alon"],
                          from_zone=s["zone"], station=b.get("station_id"), lat=lat, lon=lon,
                          zone=zone, vtype=s["vt"], dist_m=round(d, 1))
                s.update(alat=lat, alon=lon, zone=zone, sid=b.get("station_id") or None,
                         since=s["pts"], aseen=poll_ts, plat=None, plon=None, pts=None)
            else:
                s["plat"], s["plon"], s["pts"] = lat, lon, poll_ts
            s["lat"], s["lon"] = lat, lon
            dis, res = bool(b.get("is_disabled")), bool(b.get("is_reserved"))
            if dis != s["dis"] or res != s["res"]:
                self.emit(type="flag", ts=poll_ts, bike=h, station=s["sid"], disabled=dis, reserved=res)
                s["dis"], s["res"] = dis, res

        for h in arrived:
            b, zone = cur_study[h]
            kind = "enter" if h in self.prev_all else "arr"
            self.emit(type=kind, ts=poll_ts, bike=h, station=b.get("station_id") or None,
                      lat=b["lat"], lon=b["lon"], vtype=b.get("vehicle_type_id"), zone=zone,
                      batch=arr_n.get(b.get("station_id") or "", 1) if kind == "arr" else None)
            self.bikes[h] = new_state(b, zone)

        self.prev_all = set(cur_all)
        return len(departed), sum(1 for h in arrived)

    def _stations(self, poll_ts: int, ss: dict, gap: int | None, baseline: bool) -> None:
        if baseline and self.stockouts:
            # Blind for > MAX_GAP_S: close open spells at the last poll we saw.
            last = self.last_poll_ts or poll_ts
            for sid, o in self.stockouts.items():
                self._emit_stockout(sid, o, last, right_censored=True)
            self.stockouts = {}

        for st in ss["data"].get("stations", []):
            sid = st["station_id"]
            zone = self.station_zone(sid)
            if zone not in STUDY_ZONES:
                continue
            vals = [st.get("num_bikes_available"), st.get("num_docks_available"),
                    bool(st.get("is_renting", True)), bool(st.get("is_installed", True)),
                    bool(st.get("is_returning", True))]
            row = dict(ts=poll_ts, station=sid, zone=zone, bikes=vals[0], docks=vals[1],
                       renting=vals[2], installed=vals[3], returning=vals[4])
            if self.first_poll_in_batch or baseline:
                self.emit(type="station_key", **row)
            elif self.stations.get(sid) != vals:
                self.emit(type="station", **row)
            self.stations[sid] = vals

            empty = vals[0] == 0 and vals[2] and vals[3]
            o = self.stockouts.get(sid)
            if empty and o is None:
                self.stockouts[sid] = {"start": poll_ts, "zone": zone, "lc": baseline, "max_gap": 0}
            elif empty and o is not None and gap:
                o["max_gap"] = max(o["max_gap"], gap)
            elif not empty and o is not None:
                if gap:
                    o["max_gap"] = max(o["max_gap"], gap)
                self._emit_stockout(sid, self.stockouts.pop(sid), poll_ts, right_censored=False)

    def _emit_stockout(self, sid: str, o: dict, end_ts: int, right_censored: bool) -> None:
        self.emit(type="stockout", station=sid, zone=o["zone"], start_ts=o["start"], ts=end_ts,
                  end_ts=end_ts, duration_s=end_ts - o["start"], left_censored=o["lc"],
                  right_censored=right_censored, max_gap_s=o["max_gap"])


def load_state(path: Path) -> dict | None:
    if not path.exists():
        log.warning("no state at %s: this batch starts a new baseline", path)
        return None
    try:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as exc:
        log.error("state unreadable (%s): re-baselining", exc)
        return None


def save_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        json.dump(state, fh, separators=(",", ":"))
    os.replace(tmp, path)


def write_batch(out: Path, rows: list[dict], started: int, run_id: str) -> Path | None:
    if not any(r["type"] == "poll" for r in rows):
        log.warning("no successful polls; nothing written")
        return None
    d = utc(started)
    folder = out / "data" / d.strftime("%Y/%m/%d")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{d.strftime('%H%M%S')}Z_{run_id}.jsonl.gz"
    tmp = path.with_suffix(".tmp")
    # mtime=0 -> identical content gives identical bytes (reproducible files)
    with open(tmp, "wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz:
        for r in rows:
            gz.write((json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n").encode())
    os.replace(tmp, path)
    return path


def run(args, client: GBFSClient | None = None, sleep=time.sleep, clock=time.time) -> Path | None:
    client = client or GBFSClient()
    state_path = Path(args.state)
    batch = Batch(client, load_state(state_path), args.run_id, args.raw_ids)
    started = int(clock())
    deadline = started + args.duration
    batch.emit(type="batch", ts=started, run=args.run_id, duration_s=args.duration,
               resumed_from=batch.last_poll_ts)
    failures = 0
    next_poll = clock()
    while not _stop and clock() < deadline:
        try:
            res = batch.poll()
            failures = 0
            if res == "dup":
                next_poll = clock() + DUP_RECHECK_S
            else:
                next_poll += POLL_EVERY_S
        except FeedError as exc:
            failures += 1
            log.error("feed error #%d: %s", failures, exc)
            next_poll = clock() + min(POLL_EVERY_S * failures, 240)
        wait = next_poll - clock()
        if next_poll >= deadline:
            break
        if wait > 0:
            sleep(wait)
        else:
            next_poll = clock()     # fell behind (slow fetch): poll now, don't burst
    path = write_batch(Path(args.out), batch.rows, started, args.run_id)
    save_state(state_path, batch.state())
    if path:
        log.info("wrote %s (%d rows, %.1f KB)", path, len(batch.rows), path.stat().st_size / 1024)
    return path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--duration", type=int, default=810, help="seconds to keep polling (default 810 = 13.5 min)")
    ap.add_argument("--out", default="out", help="output root; files go to <out>/data/YYYY/MM/DD/")
    ap.add_argument("--state", default="state/state.json.gz", help="state carried between batches")
    ap.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID", "local"))
    ap.add_argument("--raw-ids", action="store_true", help="store bike_id verbatim instead of a hash")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)
    path = run(args)
    return 0 if path else 1


if __name__ == "__main__":
    sys.exit(main())
