"""Stage 5 (optional): weather and city cycling-volume context.

Weather: DWD observations through the free Bright Sky API
(https://api.brightsky.dev, no key; station 10729 "Mannheim" is picked
automatically for the city centre). Responses are cached under
--cache-dir, so later runs and offline runs reuse them.

City cycling volume: Stadt Mannheim publishes its Eco-Counter bike counters
on mannheim.opendatasoft.com. Checked on 2026-12-07:

* every counter is its own dataset (`<place>-...-eco-counter-v2`), holding
  ONE record whose `data` field is a JSON list of MONTHLY counts
  ({"timestamp": "2023-01-01T00:00:00+01:00", "traffic": {"counts": 7398}}),
  titled "2023 bis 2025";
* `verkehrszahler-daten-eco-counter-v2` lists the sites with location and
  lifetime totals only.

So the open data cannot be joined to an hourly Nextbike curve. Two paths:

1. monthly: Nextbike rides per month vs the counter's month. Needs at least
   MIN_COUNTER_OVERLAP_MONTHS months that both cover, which the portal's
   2023-2025 range does not give yet for data collected from Dec 2026;
2. hourly: export hourly counts yourself from the public Eco-Counter page
   (stadtmannheimdauerradzaehlstellen.eco-counter.com) as CSV and pass
   --counter-csv. Any CSV with a timestamp column and a numeric count
   column works.

Every network call fails soft: the stage then reports what it could not get.
"""

from __future__ import annotations

import json
import logging
from datetime import date, timedelta
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from analysis.offer_demand import config as C

log = logging.getLogger("enrich")

CITY_CENTRE = (49.4875, 8.4660)          # Mannheim, Paradeplatz
BRIGHTSKY_URL = "https://api.brightsky.dev/weather"
ODS_BASE = "https://mannheim.opendatasoft.com/api/explore/v2.1/catalog/datasets"
COUNTER_DATASETS = {
    "Konrad-Adenauer-Brücke": "konrad-adenauer-bruecke-verkehrszaehler-eco-counter-v2",
    "Kurpfalzbrücke (gesamt)": "kurpfalzbruecke-gesamt-verkehrszaehler-eco-counter-v2",
    "Jungbuschbrücke": "jungbuschbruecke-verkehrszaehler-eco-counter-v2",
    "Kurt-Schumacher-Brücke": "kurt-schumacher-bruecke-verkehrszaehler-eco-counter-v2",
    "Lindenhofüberführung": "lindenhofueberfuehrung-verkehrszaehler-eco-counter-v2",
    "Renzstraße": "renzstrasse-verkehrszaehler-eco-counter-v2",
    "Luzenbergstraße": "luzenbergstrasse-verkehrszaehler-eco-counter-v2",
    "Fernmeldeturm": "fernmeldeturm-verkehrszaehler-eco-counter-v2",
}
HTTP_TIMEOUT = (5, 30)


def _get_json(url: str, params: dict) -> dict:
    import requests  # local import: the rest of the pipeline works without network

    r = requests.get(url, params=params, timeout=HTTP_TIMEOUT,
                     headers={"User-Agent": "mannheim-mobility-research/0.1"})
    r.raise_for_status()
    return r.json()


# --------------------------------------------------------------------------
# Hourly demand (shared by both joins)
# --------------------------------------------------------------------------
def hourly_demand(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Mannheim rider pickups per local hour, only hours observed >= 90 %."""
    return con.execute(f"""
        WITH obs AS (SELECT hour_local, any_value(day_type) AS day_type, any_value(hour) AS hour,
                            sum(dt) / 3600.0 AS observed_frac FROM poll_grid GROUP BY 1),
        ev AS (SELECT hour_local, count(*) AS pickups FROM station_events
               WHERE zone = '{C.HOME_ZONE}' AND kind = 'dep' AND NOT is_van AND NOT in_gap GROUP BY 1)
        SELECT o.hour_local, o.day_type, o.hour, o.observed_frac, coalesce(ev.pickups, 0) AS pickups
        FROM obs o LEFT JOIN ev USING (hour_local)
        WHERE o.observed_frac >= 0.9 ORDER BY 1""").df()


# --------------------------------------------------------------------------
# Weather
# --------------------------------------------------------------------------
def _cached_weather(cache: Path) -> pd.DataFrame:
    recs = []
    for f in sorted(cache.glob("brightsky_*.json")):
        try:
            recs += json.loads(f.read_text())["weather"]
        except (OSError, ValueError, KeyError) as exc:
            log.warning("ignoring unreadable weather cache %s: %s", f, exc)
    if not recs:
        return pd.DataFrame(columns=["hour_local", "temperature", "precipitation", "wind_speed", "condition"])
    df = pd.DataFrame(recs)
    ts = pd.to_datetime(df.timestamp, utc=True).dt.tz_convert(C.TZ).dt.tz_localize(None)
    df["hour_local"] = ts.dt.floor("h")
    cols = ["hour_local", "temperature", "precipitation", "wind_speed", "condition"]
    return df[cols].drop_duplicates("hour_local", keep="last").sort_values("hour_local")


def load_weather(hours: pd.Series, cache: Path, offline: bool) -> tuple[pd.DataFrame, str | None]:
    """Hourly weather for the given local hours; fetches only what is missing."""
    cache.mkdir(parents=True, exist_ok=True)
    have = _cached_weather(cache)
    missing = set(pd.to_datetime(hours)) - set(have.hour_local)
    note = None
    if missing and not offline:
        days = sorted({h.date() for h in missing})
        start, end = days[0], days[-1] + timedelta(days=1)
        try:
            d = start
            while d < end:
                stop = min(d + timedelta(days=7), end)
                js = _get_json(BRIGHTSKY_URL, {"lat": CITY_CENTRE[0], "lon": CITY_CENTRE[1],
                                               "date": d.isoformat(), "last_date": stop.isoformat(),
                                               "tz": C.TZ})
                (cache / f"brightsky_{d}_{stop}.json").write_text(json.dumps({"weather": js["weather"]}))
                d = stop
            have = _cached_weather(cache)
        except Exception as exc:  # network, HTTP, JSON: never fatal
            note = f"Bright Sky fetch failed ({type(exc).__name__}: {exc}); using cache only."
    elif missing:
        note = f"offline: {len(missing)} hours have no cached weather."
    return have, note


def weather_effect(demand: pd.DataFrame, weather: pd.DataFrame) -> dict:
    """Demand vs weather, controlling for the daily rhythm.

    Each hour's pickups are divided by the mean for the same clock hour and
    day type (the "expected" level); the ratio is then compared with
    temperature and rain. Only meaningful with weeks of data AND weather
    that actually varied: otherwise the function says why and stops.
    """
    j = demand.merge(weather, on="hour_local", how="inner")
    out = {"hours_joined": len(j), "table": j}
    if j.empty:
        out["verdict"] = "No hours with both demand and weather."
        return out
    out["temp_range"] = (float(j.temperature.min()), float(j.temperature.max()))
    out["wet_hours"] = int((j.precipitation > 0.1).sum())
    reasons = []
    if len(j) < C.MIN_WEATHER_HOURS:
        reasons.append(f"only {len(j)} joined hours (need {C.MIN_WEATHER_HOURS})")
    if j.temperature.max() - j.temperature.min() < 5:
        reasons.append(f"temperature only varied between {out['temp_range'][0]} and {out['temp_range'][1]} °C")
    if out["wet_hours"] < 5:
        reasons.append(f"{out['wet_hours']} hours with rain")
    if reasons:
        out["verdict"] = "Weather effect not estimable yet: " + "; ".join(reasons) + "."
        return out
    expected = j.groupby(["day_type", "hour"]).pickups.transform("mean")
    j = j.assign(ratio=j.pickups / expected.replace(0, np.nan))
    out["corr_temp_ratio"] = round(float(j[["ratio", "temperature"]].corr().iloc[0, 1]), 2)
    wet = j.precipitation > 0.1
    out["ratio_wet"] = round(float(j.ratio[wet].mean()), 2)
    out["ratio_dry"] = round(float(j.ratio[~wet].mean()), 2)
    out["verdict"] = (f"Across {len(j)} hours: wet hours run at {out['ratio_wet']:.0%} of the usual level "
                      f"for that hour, dry hours at {out['ratio_dry']:.0%}; correlation of the "
                      f"demand ratio with temperature r = {out['corr_temp_ratio']}.")
    out["table"] = j
    return out


# --------------------------------------------------------------------------
# Eco-Counter
# --------------------------------------------------------------------------
def fetch_counter_monthly(dataset_id: str, cache: Path, offline: bool) -> tuple[pd.DataFrame, str | None]:
    f = cache / f"ecocounter_{dataset_id}.json"
    raw = None
    if f.exists():
        raw = json.loads(f.read_text())
    elif not offline:
        try:
            raw = _get_json(f"{ODS_BASE}/{dataset_id}/records", {"limit": 10})
            cache.mkdir(parents=True, exist_ok=True)
            f.write_text(json.dumps(raw))
        except Exception as exc:
            return pd.DataFrame(), f"Eco-Counter fetch failed ({type(exc).__name__}: {exc})."
    if raw is None:
        return pd.DataFrame(), "offline and no cached Eco-Counter data."
    rows = []
    for rec in raw.get("results", []):
        for item in json.loads(rec.get("data") or "[]"):
            rows.append((item["timestamp"], (item.get("traffic") or {}).get("counts")))
    df = pd.DataFrame(rows, columns=["timestamp", "counts"])
    if df.empty:
        return df, f"{dataset_id}: no records."
    df["month"] = pd.to_datetime(df.timestamp, utc=True).dt.tz_convert(C.TZ).dt.strftime("%Y-%m")
    return df.groupby("month", as_index=False).counts.sum(), None


def load_counter_csv(path: Path) -> pd.DataFrame:
    """Hourly counter export -> hour_local, counts. Picks the first datetime-like
    column and the first numeric column; sums duplicates (e.g. two directions)."""
    df = pd.read_csv(path, sep=None, engine="python")
    tcol = next(c for c in df.columns if pd.to_datetime(df[c], errors="coerce").notna().mean() > 0.9)
    ncol = next(c for c in df.columns if c != tcol and pd.to_numeric(df[c], errors="coerce").notna().mean() > 0.9)
    t = pd.to_datetime(df[tcol], errors="coerce")
    if getattr(t.dt, "tz", None) is not None:
        t = t.dt.tz_convert(C.TZ).dt.tz_localize(None)
    out = pd.DataFrame({"hour_local": t.dt.floor("h"), "counts": pd.to_numeric(df[ncol], errors="coerce")})
    return out.dropna().groupby("hour_local", as_index=False).counts.sum()


def counter_hourly(demand: pd.DataFrame, counter: pd.DataFrame) -> dict:
    j = demand.merge(counter, on="hour_local", how="inner")
    out = {"hours_joined": len(j), "table": j}
    if len(j) < 24:
        out["verdict"] = f"Only {len(j)} overlapping hours with the counter export; need at least a day."
        return out
    out["corr"] = round(float(j[["pickups", "counts"]].corr().iloc[0, 1]), 2)
    out["nextbike_share_pct"] = round(100 * j.pickups.sum() / j.counts.sum(), 2)
    out["verdict"] = (f"{len(j)} overlapping hours: Nextbike pickups in Mannheim equal "
                      f"{out['nextbike_share_pct']} % of the counter's passages; hourly correlation r = {out['corr']}.")
    return out


def counter_monthly(con: duckdb.DuckDBPyConnection, counter: pd.DataFrame) -> dict:
    nb = con.execute(f"""
        WITH o AS (SELECT strftime(day, '%Y-%m') AS month, sum(dt) / 86400.0 AS observed_days,
                          count(DISTINCT day) AS days FROM poll_grid GROUP BY 1),
        p AS (SELECT strftime(day, '%Y-%m') AS month, count(*) AS pickups FROM station_events
              WHERE zone = '{C.HOME_ZONE}' AND kind = 'dep' AND NOT is_van GROUP BY 1)
        SELECT o.month, round(o.observed_days, 1) AS observed_days, coalesce(p.pickups, 0) AS pickups
        FROM o LEFT JOIN p USING (month) ORDER BY 1""").df()
    out = {"nextbike_months": nb, "counter_range": None}
    if counter.empty:
        out["verdict"] = "No counter data loaded."
        return out
    out["counter_range"] = (counter.month.min(), counter.month.max())
    # a month counts only if we observed most of it
    full = nb[nb.observed_days >= 20]
    j = full.merge(counter, on="month")
    out["table"] = j
    if len(j) < C.MIN_COUNTER_OVERLAP_MONTHS:
        out["verdict"] = (f"No usable overlap: the counter series covers {out['counter_range'][0]} to "
                          f"{out['counter_range'][1]}, Nextbike months observed >= 20 days: "
                          f"{', '.join(full.month) or 'none yet'}.")
        return out
    out["corr"] = round(float(j[["pickups", "counts"]].corr().iloc[0, 1]), 2)
    out["verdict"] = f"{len(j)} overlapping months; monthly correlation r = {out['corr']}."
    return out


def run(con: duckdb.DuckDBPyConnection, cache: Path, offline: bool,
        counter_csv: Path | None = None,
        counter_dataset: str = COUNTER_DATASETS["Konrad-Adenauer-Brücke"]) -> dict:
    demand = hourly_demand(con)
    weather, wnote = load_weather(demand.hour_local, cache, offline)
    res = {"demand": demand, "weather_note": wnote, "weather": weather_effect(demand, weather)}
    monthly, cnote = fetch_counter_monthly(counter_dataset, cache, offline)
    res["counter_dataset"] = counter_dataset
    res["counter_note"] = cnote
    res["counter_monthly_raw"] = monthly
    res["counter_monthly"] = counter_monthly(con, monthly)
    if counter_csv:
        res["counter_hourly"] = counter_hourly(demand, load_counter_csv(counter_csv))
    return res
