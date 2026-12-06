#!/usr/bin/env python3
"""
check_live.py — one-off sanity check of the live VRNnextbike feed for Mannheim.

No database, no state. Prints:
  * feed version / freshness
  * station and bike counts per zone (Mannheim, Ludwigshafen, Heidelberg)
  * Mannheim stations that are empty right now (stockouts), and switched-off ones
  * the fullest Mannheim stations, free-floating and disabled bikes

Optional:
  --rotation-test SECONDS   poll repeatedly for that long and report whether
                            returned bikes reappear under their old bike_id
                            (no rotation) or a new one (rotation).
  --csv PATH                dump the Mannheim station table to CSV.

Usage:
    python ingestion/check_live.py
    python ingestion/check_live.py --rotation-test 900
"""

from __future__ import annotations

import argparse
import csv
import sys
import time
from collections import Counter
from datetime import datetime, timezone

from gbfs_common import (
    HOME_REGION_ID,
    STUDY_REGION_IDS,
    FeedError,
    GBFSClient,
    ZoneIndex,
    haversine_m,
    in_bbox,
)

HOME_ZONE = STUDY_REGION_IDS[HOME_REGION_ID]


def fmt_ts(ts: int | None) -> str:
    if not ts:
        return "-"
    dt = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone()
    return dt.strftime("%Y-%m-%d %H:%M:%S %Z")


def table(rows: list[tuple], headers: tuple[str, ...]) -> str:
    rows = [tuple("" if c is None else str(c) for c in r) for r in rows]
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h)
              for i, h in enumerate(headers)]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, widths))
    out = [line, "  ".join("-" * w for w in widths)]
    out += ["  ".join(c.ljust(w) for c, w in zip(r, widths)) for r in rows]
    return "\n".join(out)


def snapshot(client: GBFSClient) -> dict:
    si = client.get("station_information")
    ss = client.get("station_status")
    fb = client.get("free_bike_status")
    try:
        sr = client.get("system_regions")
    except FeedError:
        sr = None
    return {"si": si, "ss": ss, "fb": fb, "sr": sr}


def report(snap: dict, top: int, csv_path: str | None) -> None:
    si, ss, fb, sr = snap["si"], snap["ss"], snap["fb"], snap["sr"]
    zones = ZoneIndex.build(si, sr)
    info = {s["station_id"]: s for s in si["data"]["stations"]}
    status = {s["station_id"]: s for s in ss["data"]["stations"]}
    bikes = fb["data"]["bikes"]

    now = int(time.time())
    print(f"GBFS version  : {fb.get('version')}   ttl {fb.get('ttl')} s")
    print(f"free_bike_status updated {fmt_ts(fb.get('last_updated'))} "
          f"({now - int(fb.get('last_updated', now))} s ago)")
    print(f"station_status   updated {fmt_ts(ss.get('last_updated'))}")
    print(f"Whole VRN feed: {len(info)} stations, {len(bikes)} bikes\n")

    # ---- per-zone summary ----------------------------------------------
    st_zone = Counter(ZoneIndex.zone_for_region(str(s.get("region_id") or "")) for s in info.values())
    bike_zone = Counter(zones.zone_for_bike(b) for b in bikes)
    rows = []
    for z in list(STUDY_REGION_IDS.values()) + ["other"]:
        z_stations = [sid for sid, s in info.items()
                      if ZoneIndex.zone_for_region(str(s.get("region_id") or "")) == z]
        empty = sum(1 for sid in z_stations if status.get(sid, {}).get("num_bikes_available") == 0)
        rows.append((z, st_zone[z], bike_zone[z], empty))
    print(table(rows, ("zone", "stations", "bikes", "empty stations")))

    bbox_st = sum(1 for s in info.values() if in_bbox(s["lat"], s["lon"]))
    print(f"\n(For comparison: {bbox_st} stations fall inside the rough Mannheim bbox; "
          f"the bbox also catches Ludwigshafen across the Rhine, hence region_id.)\n")

    # ---- Mannheim stations ---------------------------------------------
    ma = []
    for sid, s in info.items():
        if str(s.get("region_id")) != HOME_REGION_ID:
            continue
        st = status.get(sid, {})
        ma.append({
            "station_id": sid, "name": s.get("name"), "lat": s["lat"], "lon": s["lon"],
            "capacity": s.get("capacity"), "bikes": st.get("num_bikes_available"),
            "docks": st.get("num_docks_available"), "renting": st.get("is_renting"),
            "installed": st.get("is_installed"), "virtual": s.get("is_virtual_station"),
            "last_reported": st.get("last_reported"),
        })
    total_bikes_ma = sum(r["bikes"] or 0 for r in ma)
    print(f"Mannheim: {len(ma)} stations, {total_bikes_ma} bikes docked at stations, "
          f"{bike_zone[HOME_ZONE]} bikes in zone incl. free-floating\n")

    stockouts = sorted((r for r in ma if r["bikes"] == 0 and r["renting"] and r["installed"]),
                       key=lambda r: r["name"] or "")
    print(f"STOCKOUTS right now (0 bikes, installed & renting): {len(stockouts)}")
    if stockouts:
        print(table([(r["station_id"], r["name"], r["capacity"], fmt_ts(r["last_reported"]))
                     for r in stockouts], ("station_id", "name", "capacity", "last_reported")))
    off = [r for r in ma if not (r["renting"] and r["installed"])]
    if off:
        print(f"\nSwitched off / not renting: {len(off)}")
        print(table([(r["station_id"], r["name"], r["bikes"]) for r in off],
                    ("station_id", "name", "bikes")))

    print(f"\nTop {top} fullest Mannheim stations:")
    full = sorted(ma, key=lambda r: -(r["bikes"] or 0))[:top]
    print(table([(r["station_id"], r["name"], r["bikes"], r["capacity"]) for r in full],
                ("station_id", "name", "bikes", "capacity")))

    # ---- bikes -----------------------------------------------------------
    ma_bikes = [b for b in bikes if zones.zone_for_bike(b) == HOME_ZONE]
    free = [b for b in ma_bikes if not b.get("station_id")]
    disabled = [b for b in ma_bikes if b.get("is_disabled")]
    reserved = [b for b in ma_bikes if b.get("is_reserved")]
    vt = Counter(b.get("vehicle_type_id") for b in ma_bikes)
    print(f"\nMannheim bikes: {len(ma_bikes)} total | {len(free)} free-floating | "
          f"{len(disabled)} disabled | {len(reserved)} reserved")
    print("By vehicle_type_id: " + ", ".join(f"{k}: {v}" for k, v in vt.most_common()))
    ids = [b["bike_id"] for b in bikes]
    print(f"bike_id format: {len(set(ids))} unique of {len(ids)}, e.g. {ids[0][:12]}... "
          f"(len {len(ids[0])}); opaque ids => expect rotation after each rental (GBFS >= 2.1)")

    if csv_path:
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(ma[0].keys()))
            w.writeheader()
            w.writerows(ma)
        print(f"\nWrote {len(ma)} Mannheim stations to {csv_path}")


def rotation_test(client: GBFSClient, seconds: int) -> None:
    """Watch the feed and classify what happens to vanished ids.

    If nextbike did NOT rotate, bikes that disappear (rented) would come back
    later under the same id somewhere else. With rotation, vanished ids never
    return and every return shows up as a brand-new id.
    """
    print(f"\nRotation test: polling every 60 s for {seconds} s ...")
    track: dict[str, list[tuple[int, float, float]]] = {}  # id -> [(ts, lat, lon)]
    polls: list[int] = []
    end = time.time() + seconds
    while True:
        fb = client.get("free_bike_status")
        ts = int(fb["last_updated"])
        if not polls or ts != polls[-1]:
            polls.append(ts)
            for b in fb["data"]["bikes"]:
                track.setdefault(b["bike_id"], []).append((ts, b["lat"], b["lon"]))
            print(f"  poll {len(polls)}: {len(fb['data']['bikes'])} bikes", flush=True)
        if time.time() >= end:
            break
        time.sleep(60)

    if len(polls) < 3:
        print("Not enough polls for a verdict; run longer.")
        return
    index = {t: i for i, t in enumerate(polls)}
    vanished = [b for b, s in track.items() if s[-1][0] != polls[-1]]
    new = [b for b, s in track.items() if s[0][0] != polls[0]]
    came_back = []   # (id, gap in polls, metres between last and next fix)
    jumps = 0        # consecutive fixes >= 50 m apart while present
    for bid, s in track.items():
        for (t1, la1, lo1), (t2, la2, lo2) in zip(s, s[1:]):
            d = haversine_m(la1, lo1, la2, lo2)
            if index[t2] - index[t1] > 1:
                came_back.append((bid, index[t2] - index[t1] - 1, round(d)))
            elif d >= 50:
                jumps += 1
    print(f"\n{len(polls)} polls over {(polls[-1] - polls[0]) // 60} min")
    print(f"  ids that vanished (rentals or removals):  {len(vanished)}")
    print(f"  brand-new ids that appeared (returns):     {len(new)}")
    print(f"  ids that vanished and came back:           {len(came_back)}")
    for bid, gap, d in came_back[:10]:
        print(f"     {bid[:12]}... missing {gap} poll(s), back {d} m from last fix")
    print(f"  position jumps >= 50 m without vanishing:  {jumps} (GPS flicker or moves)")
    far = [c for c in came_back if c[2] >= 50]
    if new and not far:
        print("  VERDICT: ids are rotated: returns appear as new ids. Trip pairing must "
              "be probabilistic (poller.py match_method='id_rotation').")
    elif far:
        print("  VERDICT: some ids came back far from where they left, so the feed does "
              "not always rotate; same_id matching will catch those trips exactly.")
    else:
        print("  VERDICT: inconclusive (no returns seen). Run longer, e.g. 1800 s.")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Live sanity check: VRNnextbike in Mannheim")
    ap.add_argument("--top", type=int, default=10, help="how many fullest stations to list")
    ap.add_argument("--csv", help="write Mannheim station table to this CSV file")
    ap.add_argument("--rotation-test", type=int, metavar="SECONDS",
                    help="also watch the feed this long to check bike_id rotation")
    args = ap.parse_args(argv)

    client = GBFSClient()
    try:
        report(snapshot(client), args.top, args.csv)
        if args.rotation_test:
            rotation_test(client, args.rotation_test)
    except FeedError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
