"""Stage 6: interactive map, charts and the Markdown report.

Outputs (all in --out, default reports/latest/):
    map.html      Folium map: stockout severity, dormant places, net flow,
                  rider desire lines, top unmet-demand cells
    charts.html   Plotly: hourly demand, starvation heatmap, station Pareto,
                  idle-time survival, trip classes, morning sources and sinks
    report.md     Rebalancing & new-station report with a data-sufficiency
                  table up front; every section says how far to trust it
    tables/*.csv  every table behind the report, for your own analysis
    stations.geojson  station layer with all rates (GeoPandas; opens in QGIS)
    od_lines.geojson  rider desire lines (heuristic OD)
"""

from __future__ import annotations

import math
from datetime import datetime
from pathlib import Path

import pandas as pd

from analysis.offer_demand import config as C

# Palette (validated reference palette from the dataviz guidelines):
# categorical slots, one sequential hue, and a blue <-> red diverging pair.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
SEQ = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
DIV_NEG, DIV_MID, DIV_POS = "#ec4647", "#d9d9d9", "#257de0"   # source / balanced / sink
GREY = "#9c9c9c"
CENTRE = (49.4875, 8.4660)


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------
def _lerp_hex(a: str, b: str, t: float) -> str:
    a_, b_ = [int(a[i:i + 2], 16) for i in (1, 3, 5)], [int(b[i:i + 2], 16) for i in (1, 3, 5)]
    return "#" + "".join(f"{round(x + (y - x) * t):02x}" for x, y in zip(a_, b_))


def seq_color(v: float | None) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return GREY
    v = min(max(float(v), 0.0), 1.0) * (len(SEQ) - 1)
    i = min(int(v), len(SEQ) - 2)
    return _lerp_hex(SEQ[i], SEQ[i + 1], v - i)


def div_color(v: float, scale: float) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return GREY
    t = max(-1.0, min(1.0, v / scale)) if scale else 0.0
    return _lerp_hex(DIV_MID, DIV_POS, t) if t >= 0 else _lerp_hex(DIV_MID, DIV_NEG, -t)


def md_table(df: pd.DataFrame, max_rows: int = 20, cols: list[str] | None = None) -> str:
    if df is None or len(df) == 0:
        return "_(no rows)_\n"
    d = df[cols] if cols else df
    d = d.head(max_rows)

    def fmt(x):
        if isinstance(x, float):
            return "" if math.isnan(x) else f"{x:,.2f}".rstrip("0").rstrip(".")
        if isinstance(x, (pd.Timestamp, datetime)):
            return x.strftime("%Y-%m-%d" if (x.hour, x.minute, x.second) == (0, 0, 0) else "%Y-%m-%d %H:%M")
        return str(x).replace("|", "/")
    lines = ["| " + " | ".join(map(str, d.columns)) + " |", "|" + "---|" * len(d.columns)]
    lines += ["| " + " | ".join(fmt(v) for v in row) + " |" for row in d.itertuples(index=False)]
    more = f"\n_{len(df) - max_rows} more rows in the CSV._" if len(df) > max_rows else ""
    return "\n".join(lines) + more + "\n"


def best_cell(ss: pd.DataFrame) -> tuple[str, str]:
    """Band / day type with the most observation, preferring the weekday morning."""
    if ss.empty:
        return "weekday", "morning_peak"
    if ((ss.day_type == "weekday") & (ss.band == "morning_peak")).any():
        return "weekday", "morning_peak"
    top = ss.groupby(["day_type", "band"]).n_days.max().sort_values(ascending=False).index[0]
    return top


# --------------------------------------------------------------------------
# Map
# --------------------------------------------------------------------------
def build_map(rates: pd.DataFrame, ss: pd.DataFrame, od: pd.DataFrame, unmet: pd.DataFrame,
              path: Path, banner: str) -> None:
    import folium

    m = folium.Map(location=CENTRE, zoom_start=13, tiles="OpenStreetMap", control_scale=True)

    sev = folium.FeatureGroup(name="Stockout severity (peak-hour starvation)", show=True)
    dormant = folium.FeatureGroup(name="Dormant / never stocked", show=True)
    for r in rates.itertuples():
        if pd.isna(r.lat):
            continue
        if r.dormant:
            folium.CircleMarker((r.lat, r.lon), radius=3, color=GREY, fill=True, fill_opacity=0.6,
                                weight=1, tooltip=f"{r.name}: dormant (empty all window, no rides)"
                                ).add_to(dormant)
            continue
        s = r.starvation_peak if pd.notna(r.starvation_peak) else r.starvation_all
        sat = "n/a (no capacity in feed)" if pd.isna(r.saturation) else f"{r.saturation:.0%}"
        popup = (f"<b>{r.name}</b> ({r.zone})<br>empty, peak hours: "
                 f"{'n/a' if pd.isna(r.starvation_peak) else f'{r.starvation_peak:.0%}'}<br>"
                 f"empty, all hours: {r.starvation_all:.0%}<br>full: {sat}<br>"
                 f"rider pickups / drop-offs: {r.rider_pickups} / {r.rider_dropoffs}<br>"
                 f"van pickups / drop-offs: {r.van_pickups} / {r.van_dropoffs}<br>"
                 f"observed: {r.observed_h:.1f} h over {r.days_observed} day(s)")
        folium.CircleMarker(
            (r.lat, r.lon), radius=4 + 1.6 * math.sqrt(r.rider_pickups + r.rider_dropoffs),
            color="#ffffff", weight=1, fill=True, fill_color=seq_color(s), fill_opacity=0.9,
            tooltip=f"{r.name}: {s:.0%} empty" if pd.notna(s) else r.name,
            popup=folium.Popup(popup, max_width=320)).add_to(sev)

    day_type, band = best_cell(ss)
    cell = ss[(ss.day_type == day_type) & (ss.band == band)]
    net = folium.FeatureGroup(name=f"Net rider flow per day, {day_type} {band.replace('_', ' ')}", show=False)
    scale = max(5.0, cell.net_rider_per_day.abs().quantile(0.9)) if len(cell) else 5.0
    for r in cell.itertuples():
        folium.CircleMarker(
            (r.lat, r.lon), radius=4 + 2 * math.sqrt(abs(r.net_rider_per_day)), color="#ffffff",
            weight=1, fill=True, fill_color=div_color(r.net_rider_per_day, scale), fill_opacity=0.9,
            tooltip=(f"{r.name}: {r.net_rider_per_day:+.0f}/day "
                     f"({'sink' if r.net_rider_per_day > 0 else 'source' if r.net_rider_per_day < 0 else 'balanced'})"
                     f", van {r.net_van_per_day:+.0f}/day, {r.n_days} day(s)")).add_to(net)

    lines = folium.FeatureGroup(name="Rider desire lines (heuristic OD, >= 2 trips)", show=False)
    for r in od.itertuples():
        folium.PolyLine([(r.start_lat, r.start_lon), (r.end_lat, r.end_lon)],
                        weight=1 + 1.5 * math.sqrt(r.trips), color=SERIES[0], opacity=0.45,
                        tooltip=f"{r.trips} trips (confidence-weighted {r.weighted_trips})").add_to(lines)

    notify = folium.FeatureGroup(name="Top unmet-demand cells (Notify-Me candidates)", show=True)
    names = rates.set_index("station")
    for st, g in unmet.groupby("station"):
        if st not in names.index:
            continue
        s = names.loc[st]
        txt = "<br>".join(f"{x.day_type} {x.band}: ~{x.est_unmet_pickups} missed pickups, "
                          f"{x.starvation_pct}% empty" for x in g.itertuples())
        folium.CircleMarker((s.lat, s.lon), radius=14, color=SERIES[1], weight=3, fill=False,
                            popup=folium.Popup(f"<b>{s['name']}</b><br>{txt}", max_width=320),
                            tooltip=f"{s['name']}: unmet-demand candidate").add_to(notify)

    for fg in (sev, dormant, net, lines, notify):
        fg.add_to(m)
    folium.LayerControl(collapsed=False).add_to(m)

    legend = f"""
    <div style="position:fixed;bottom:18px;left:12px;z-index:9999;background:#fff;padding:10px 12px;
                border-radius:6px;font:12px/1.4 system-ui,sans-serif;color:#191919;
                box-shadow:0 1px 4px rgba(0,0,0,.25);max-width:330px">
      <b>VRNnextbike Mannheim: offer vs demand</b><br>
      <span style="display:inline-block;width:120px;height:9px;background:linear-gradient(90deg,{SEQ[0]},{SEQ[3]},{SEQ[-1]})"></span>
      share of time empty (0 &rarr; 100 %)<br>
      size = rider pickups + drop-offs &middot; <span style="color:{GREY}">&#9679;</span> dormant
      &middot; <span style="color:{SERIES[1]}">&#9711;</span> unmet-demand cell<br>
      net flow layer: <span style="color:{DIV_NEG}">&#9679; source</span> /
      <span style="color:{DIV_POS}">&#9679; sink</span><br>
      <i>{banner}</i>
    </div>"""
    m.get_root().html.add_child(folium.Element(legend))
    m.save(str(path))


# --------------------------------------------------------------------------
# Charts
# --------------------------------------------------------------------------
def _layout(fig, title: str, ytitle: str, xtitle: str = "") -> None:
    fig.update_layout(title=title, template="plotly_white", font=dict(family="system-ui, sans-serif", size=13),
                      yaxis_title=ytitle, xaxis_title=xtitle, legend=dict(orientation="h", y=1.08),
                      margin=dict(l=60, r=20, t=70, b=50), hovermode="x unified", bargap=0.15)


def build_charts(res: dict, path: Path, banner: str) -> None:
    import plotly.graph_objects as go

    figs = []
    h = res["sd"]["hourly"].copy()
    h["label"] = h.hour_local.dt.strftime("%a %H:%M")
    partial = h.observed_frac < 0.9
    f = go.Figure()
    for col, name, color in (("rider_pickups", "Rider pickups", SERIES[0]),
                             ("rider_dropoffs", "Rider drop-offs", SERIES[1]),
                             ("van_events", "Van pickups + drop-offs", SERIES[2])):
        f.add_bar(x=h.label, y=h[col], name=name, marker_color=color,
                  marker_opacity=[0.35 if p else 1 for p in partial],
                  customdata=h.observed_frac, hovertemplate="%{y} (hour %{customdata:.0%} observed)")
    _layout(f, "Mannheim: pickups and drop-offs per local hour (faded = hour not fully observed)",
            "events per hour")
    figs.append(f)

    sh = res["station_hour_top"]
    if len(sh):
        piv = sh.pivot_table(index="name", columns="hour_local", values="share_empty")
        piv = piv.loc[piv.mean(axis=1).sort_values().index]
        f = go.Figure(go.Heatmap(z=piv.values, x=[c.strftime("%a %H:%M") for c in piv.columns], y=piv.index,
                                 colorscale=[[i / (len(SEQ) - 1), c] for i, c in enumerate(SEQ)],
                                 zmin=0, zmax=1, colorbar=dict(title="empty", tickformat=".0%"),
                                 hovertemplate="%{y}<br>%{x}: %{z:.0%} of the hour empty<extra></extra>"))
        _layout(f, "Starvation heatmap: 25 Mannheim stations with most empty hours (blank = not observed)", "")
        f.update_layout(height=700, hovermode="closest")
        figs.append(f)

    p = res["fleet"]["pareto"]
    if len(p) and "cum_share_pickups" in p:
        f = go.Figure()
        f.add_scatter(x=p.cum_share_stations, y=p.cum_share_pickups, mode="lines", name="Mannheim stations",
                      line=dict(color=SERIES[0], width=2), text=p.name,
                      hovertemplate="%{text}<br>top %{x:.0%} of stations = %{y:.0%} of pickups<extra></extra>")
        f.add_scatter(x=[0, 1], y=[0, 1], mode="lines", name="equal share", line=dict(color=GREY, width=1, dash="dot"))
        _layout(f, "Station Pareto: share of rider pickups by share of stations", "cumulative share of pickups",
                "cumulative share of stations (busiest first)")
        f.update_layout(xaxis_tickformat=".0%", yaxis_tickformat=".0%", hovermode="closest")
        figs.append(f)

    km = res["fleet"]["dwell"].get("km")
    if km is not None:
        f = go.Figure(go.Scatter(x=km.t_h, y=km.survival, mode="lines", line=dict(shape="hv", color=SERIES[0], width=2),
                                 name="still parked", hovertemplate="%{x:.1f} h: %{y:.0%} still parked<extra></extra>"))
        _layout(f, "Idle time between rentals (Kaplan-Meier; spells that started inside the window)",
                "share of bikes still parked", "hours since the bike was parked")
        f.update_layout(yaxis_tickformat=".0%", showlegend=False, hovermode="closest")
        figs.append(f)

    cs = res["trips"]["class_shares"]
    if len(cs):
        f = go.Figure()
        f.add_bar(x=cs.trip_class, y=cs.rider_trips_pct, name="all rider trips", marker_color=SERIES[0])
        f.add_bar(x=cs.trip_class, y=cs.high_conf_trips_pct, name="match confidence >= 0.5", marker_color=SERIES[1])
        _layout(f, "Trip classes (heuristic pairing: compare the two bars)", "% of rider trips")
        figs.append(f)

    ss = res["sd"]["sources_sinks"]
    day_type, band = best_cell(ss)
    cell = ss[(ss.day_type == day_type) & (ss.band == band)].sort_values("net_rider_per_day")
    cell = pd.concat([cell.head(10), cell.tail(10)]).drop_duplicates("station")
    if len(cell):
        # each arm scaled to its own extreme so modest sources are not washed out
        pos = max(5.0, cell.net_rider_per_day.clip(lower=0).max())
        neg = max(5.0, -cell.net_rider_per_day.clip(upper=0).min())
        f = go.Figure(go.Bar(x=cell.net_rider_per_day, y=cell.name, orientation="h",
                             marker_color=[div_color(v, pos if v >= 0 else neg) for v in cell.net_rider_per_day],
                             hovertemplate="%{y}: %{x:+.0f} bikes/day<extra></extra>"))
        _layout(f, f"Sources (lose bikes) and sinks (gain bikes): {day_type} {band.replace('_', ' ')}",
                "", "net rider drop-offs minus pickups per day")
        f.update_layout(height=650, hovermode="closest")
        figs.append(f)

    parts = [f"<p style='font:14px system-ui;color:#666;margin:12px 24px'>{banner}</p>"]
    for i, fig in enumerate(figs):
        parts.append(fig.to_html(full_html=False, include_plotlyjs=(i == 0)))
    path.write_text("<!DOCTYPE html><html><head><meta charset='utf-8'><title>Nextbike Mannheim charts</title>"
                    "</head><body>" + "\n".join(parts) + "</body></html>", encoding="utf-8")


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------
def sufficiency(cov, fleet_ready: bool, enrich_res: dict | None) -> pd.DataFrame:
    w = (enrich_res or {}).get("weather", {})
    rows = [
        ("Observed hours (rates beyond anecdotes)", f">= {C.MIN_OBSERVED_HOURS} h", f"{cov.observed_h} h",
         cov.observed_h >= C.MIN_OBSERVED_HOURS),
        ("Weekdays with >= 12 h observed", f">= {C.MIN_DAYS_PER_DAYTYPE}", cov.weekday_days,
         cov.weekday_days >= C.MIN_DAYS_PER_DAYTYPE),
        ("Weekend days with >= 12 h observed", f">= {C.MIN_DAYS_PER_DAYTYPE}", cov.weekend_days,
         cov.weekend_days >= C.MIN_DAYS_PER_DAYTYPE),
        ("History for the 48 h ghost-bike rule", f">= {C.GHOST_MIN_PARKED_H} h span", f"{cov.span_h} h", fleet_ready),
        ("Weather join", f">= {C.MIN_WEATHER_HOURS} h with varying weather",
         f"{w.get('hours_joined', 0)} h", "not estimable" not in w.get("verdict", "not estimable")),
    ]
    df = pd.DataFrame(rows, columns=["check", "needed", "have", "ok"])
    df["status"] = df.ok.map({True: "ok", False: "NOT YET"})
    return df.drop(columns="ok")


def recommendations(res: dict, enough: bool) -> list[str]:
    """Plain, data-backed recommendations; each names its evidence."""
    strength = ("evidence: several days" if enough else
                "evidence: thin (less than three days per day type). Treat as a hypothesis to watch")
    out = []
    unmet = res["sd"]["unmet"]
    if len(unmet):
        top = unmet.head(5)
        items = "; ".join(f"**{r.name}** ({r.day_type} {r.band.replace('_', ' ')}, ~{r.est_unmet_pickups} missed "
                          f"pickups, empty {r.starvation_pct}% of the time)" for r in top.itertuples())
        out.append(f"**Notify-Me / request feature first at:** {items}. These are the cells where an empty "
                   f"station most likely cost rides: riders picked up bikes there in the time it was "
                   f"stocked, and it then sat empty for hours. Every alert request logged there turns this estimate into measured "
                   f"demand. _{strength}._")
    ss = res["sd"]["sources_sinks"]
    rates = res["sd"]["station_rates"].set_index("station")
    day_type, band = best_cell(ss)
    cell = ss[(ss.day_type == day_type) & (ss.band == band)]
    src = cell[cell.role == "source"].copy()
    snk = cell[cell.role == "sink"].copy()
    if len(src):
        src["starv"] = src.station.map(rates.starvation_peak)
        hot = src.sort_values(["starv", "net_rider_per_day"], ascending=[False, True]).head(5)
        out.append("**Pre-stock before the " + band.replace("_", " ") + f" ({day_type}):** " + "; ".join(
            f"{r.name} (net {r.net_rider_per_day:+.0f} bikes/day, empty "
            f"{'n/a' if pd.isna(r.starv) else f'{r.starv:.0%}'} of peak time)" for r in hot.itertuples())
            + f". These lose bikes to riders in that window. _{strength}._")
    if len(snk):
        top = snk.sort_values("net_rider_per_day", ascending=False).head(5)
        out.append("**Collect surplus from sinks after the " + band.replace("_", " ") + ":** " + "; ".join(
            f"{r.name} ({r.net_rider_per_day:+.0f}/day, van already {r.net_van_per_day:+.0f}/day)"
            for r in top.itertuples()) + f". _{strength}._")
    if len(src) and len(snk):
        out.append("**Rider incentive credit:** reward rides that start at the sinks above and end at "
                   "the sources (the reverse of the peak flow), for example a free-minutes credit in the "
                   "hours after the peak. That moves bikes back without a van. Size the credit once "
                   "the Bike Alert app records how many riders take up the offer.")
    out.append("**New station placement:** GBFS shows where bikes ARE missing, not where riders would "
               "start if a station existed. Station-level unmet demand above points to more capacity "
               "at existing places. Proposals for new places need the Bike Alert pins (requests at "
               "custom locations), so treat this report as the baseline that those requests are "
               "compared against.")
    return out


def write_report(res: dict, path: Path, tables_dir: Path, map_ok: bool, charts_ok: bool) -> None:
    cov, tr, sd, fl, en = res["coverage"], res["trips"], res["sd"], res["fleet"], res.get("enrich")
    suff = sufficiency(cov, fl["ghost_ready"], en)
    enough = cov.weekday_days >= C.MIN_DAYS_PER_DAYTYPE and cov.observed_h >= C.MIN_OBSERVED_HOURS
    L = []
    L.append("# VRNnextbike Mannheim: offer & demand report\n")
    L.append(f"Generated {datetime.now():%Y-%m-%d %H:%M} from {cov.files} batch files, {cov.events:,} events. "
             f"Window: **{cov.first_local} to {cov.last_local}** (Europe/Berlin), {cov.span_h} h span, "
             f"**{cov.observed_h} h observed** ({cov.coverage_ratio:.0%}).\n")
    if not enough:
        L.append("> **Read this first: the history is still short.** Everything below is computed correctly "
                 "on the data that exists, but with less than three days per day type the rankings show "
                 "what happened in this window, not what usually happens. Weekday vs weekend comparisons, "
                 "the 48 h ghost-bike rule and weather effects are marked NOT YET where they cannot be "
                 "answered. Re-run as data accumulates; the same commands produce the full report.\n")
    L.append("## Data sufficiency\n")
    L.append(md_table(suff))
    L.append("Observed hours per day:\n")
    L.append(md_table(cov.days))
    if cov.gaps:
        L.append("Collection gaps longer than the poll cap (events inside them count in totals, "
                 "not in timing):\n")
        L.append(md_table(pd.DataFrame(cov.gaps)))
    L.append(f"Duplicate events dropped while loading: {cov.duplicates_dropped}.\n")

    L.append("## 1. Ingestion and cleaning\n")
    L.append("The collector stores an event stream (station keyframes and changes, stockout spells, bike "
             "pickups / drop-offs / moves) rather than raw feed copies. Snapshots are deduplicated by "
             "`last_updated`; each one stands for the time to the next snapshot, capped at "
             f"{C.MAX_POLL_WEIGHT_S} s, so hand-offs between batches count as unobserved. Zones come "
             "from the operator's region_id (195 Mannheim, 266 Ludwigshafen, 194 Heidelberg), not a "
             "bounding box. Vehicle classes (from the live vehicle_types feed):\n")
    L.append(md_table(tr["events"]))
    L.append("Cargo bikes are tracked but excluded from pickup / drop-off flow metrics, because they follow "
             "their own return rules. Station availability (starvation) counts every bike the station "
             "reports, since station_status does not split by type.\n")

    L.append("## 2. Trips and rebalancing\n")
    L.append("**Caveat that shapes this whole section:** nextbike gives a bike a new id after every rental, "
             "so trips are reconstructed by matching each drop-off to a plausible earlier pickup (same "
             "vehicle type, realistic speed). Pickup and drop-off counts per station are exact. Trip "
             "origin-destination pairs are not: the table shows how many trips had a unique match.\n")
    L.append(md_table(tr["status"]))
    L.append("Match confidence of rider trips (1 = only one candidate pickup fitted):\n")
    L.append(md_table(tr["confidence"]))
    L.append("Van rebalancing tags (why a trip was excluded):\n")
    L.append(md_table(tr["van_reasons"]))
    ev = tr["events"].groupby("kind").van_tagged.sum()
    vp, vd = int(ev.get("dep", 0)), int(ev.get("arr", 0))
    L.append(f"Van-tagged pickups: {vp}, van-tagged drop-offs: {vd}. A van that loads bikes has to "
             "unload them somewhere, so the two should be of similar size. "
             + ("They are not: many tagged pickups are probably rider bursts (for example a late train "
                "emptying at the Hauptbahnhof) or bikes taken to the workshop. Treat the van tag as an "
                "upper bound and tune `VAN_*` in config.py as more data comes in.\n"
                if vd < 0.5 * vp or vp < 0.5 * vd else "They roughly match.\n"))
    L.append("Trip classes, all rider trips vs high-confidence matches only:\n")
    L.append(md_table(tr["class_shares"]))
    L.append(md_table(tr["classes"]))
    L.append("Exact check without any pairing: rider pickups vs drop-offs per zone. A zone that loses "
             "more bikes than it gains sent at least that many rides elsewhere:\n")
    L.append(md_table(sd["zone_balance"]))

    L.append("## 3. Offer vs censored demand\n")
    peak_txt = ("weekday 07-10 and 16-19, weekend 11-18")
    L.append(f"Starvation = share of active time with 0 bikes; peak hours are {peak_txt}. Saturation needs a "
             "capacity, which the feed gives for only some places. "
             f"{int(sd['station_rates'].saturation.notna().sum())} of {len(sd['station_rates'])} stations "
             "have one.\n")
    L.append(f"**Dormant places** (empty all window, no rides at all: seasonal, closed or never stocked; "
             f"kept out of every ranking): {len(sd['dormant'])}\n")
    L.append(md_table(sd["dormant"]))
    L.append(f"### Top {C.TOP_N_HOTSPOTS} starvation hotspots per band and day type (Mannheim)\n")
    L.append("`sufficient` is false while a cell has fewer than "
             f"{C.MIN_DAYS_PER_DAYTYPE} observed days.\n")
    hs = sd["hotspots"]
    for (dt, b), g in hs.groupby(["day_type", "band"], sort=False):
        L.append(f"**{dt}, {b.replace('_', ' ')}**\n")
        L.append(md_table(g, max_rows=C.TOP_N_HOTSPOTS,
                          cols=["rank", "name", "starvation_pct", "empty_h", "observed_h", "n_days",
                                "pickups", "est_unmet_pickups"]))
    missing = {(d, b) for d in ("weekday", "weekend") for b, _, _ in C.BANDS} - set(
        map(tuple, hs[["day_type", "band"]].drop_duplicates().to_numpy()))
    if missing:
        L.append("Not observed at all yet: " + ", ".join(f"{d} {b.replace('_', ' ')}" for d, b in sorted(missing)) + ".\n")
    L.append("### Estimated unmet pickups (censored demand)\n")
    L.append("Rate of rider pickups while the station had bikes, shrunk towards the zone average, times the "
             "hours it was empty. Only cells with at least one observed rider pickup are listed. An order "
             "of magnitude, not a forecast.\n")
    L.append(md_table(sd["unmet"], cols=["name", "day_type", "band", "est_unmet_pickups", "starvation_pct",
                                         "empty_h", "pickups", "stocked_h", "pickups_per_stocked_h", "n_days"]))
    day_type, band = best_cell(sd["sources_sinks"])
    cell = sd["sources_sinks"][(sd["sources_sinks"].day_type == day_type) & (sd["sources_sinks"].band == band)]
    L.append(f"### Net sources and sinks: {day_type} {band.replace('_', ' ')}\n")
    L.append("Rider drop-offs minus pickups per observed day (van moves excluded and shown separately).\n")
    cols = ["name", "n_days", "pickups", "dropoffs", "net_rider_per_day", "net_van_per_day", "role"]
    L.append("Strongest sources:\n")
    L.append(md_table(cell.sort_values("net_rider_per_day").head(10), cols=cols))
    L.append("Strongest sinks:\n")
    L.append(md_table(cell.sort_values("net_rider_per_day", ascending=False).head(10), cols=cols))

    L.append("## 4. Fleet utilisation and ghost-bike audit\n")
    fr = fl["fleet_ratio"].iloc[0]
    L.append(f"Bikes in the study area (average): {fr.bikes_in_study_area:.0f}. Rider pickups per bike per "
             f"day: **{fr.rider_pickups_per_bike_per_day}** (fleet level). Per-bike ride counts and a per-bike "
             "Pareto curve are not computable, because the id changes with every rental. Station-level "
             "concentration instead:\n")
    ps = fl["pareto_stats"]
    if ps:
        L.append(f"**{ps['stations_for_80pct']} of {ps['stations']} active Mannheim stations "
                 f"({ps['share_for_80pct']:.0%}) account for 80 % of {ps['total_pickups']} rider pickups.**\n")
    d = fl["dwell"]
    if d.get("km") is not None:
        def h(x):
            return "beyond the window" if x is None else f"{x:.1f} h"
        L.append(f"Idle time between rentals (Kaplan-Meier over {d['n']} parking spells that began inside the "
                 f"window, {d['n_closed']} ended by a pickup): 25 % are picked up within {h(d['p25_h'])}, "
                 f"half within {h(d['median_h'])}, 75 % within {h(d['p75_h'])}. The longest spell we could "
                 f"see is {d['max_observable_h']:.1f} h, so long idle tails are still cut off.\n")
    ga = fl["ghost_audit"]
    if fl["ghost_ready"]:
        q = ga[ga.qualifies_ghost]
        L.append(f"**Ghost / likely broken bikes** (standard bikes idle >= {C.GHOST_MIN_PARKED_H} h at a hub "
                 f"while >= {C.GHOST_MIN_NEIGHBOUR_DEPARTURES} other bikes were rented there): {len(q)}\n")
        L.append(md_table(q, cols=["bike", "station_name", "idle_h", "neighbour_pickups", "moves", "idle_since_local"]))
    else:
        L.append(f"**Ghost-bike rule: NOT YET.** It needs {C.GHOST_MIN_PARKED_H} h of history; we have "
                 f"{cov.span_h} h. Watchlist instead: bikes idle >= {C.WATCHLIST_MIN_PARKED_H} h at hub "
                 f"stations (left_censored = parked since before collection began, so idle time is a "
                 f"lower bound): {len(ga)} bikes.\n")
        L.append(md_table(ga, max_rows=15, cols=["bike", "station_name", "vclass", "idle_h", "neighbour_pickups",
                                                 "left_censored"]))
    L.append(f"Bikes the feed currently marks as disabled: {len(fl['disabled_now'])}. The feed has not "
             "flagged any bike as disabled so far, so broken bikes can only be inferred from idle time.\n")

    L.append("## 5. Context: weather and city cycling volume\n")
    if en:
        L.append(f"Weather (DWD via Bright Sky): {en['weather']['verdict']}\n")
        if en.get("weather_note"):
            L.append(f"_{en['weather_note']}_\n")
        L.append(f"Eco-Counter ({en['counter_dataset']}): {en['counter_monthly']['verdict']}\n")
        if en.get("counter_note"):
            L.append(f"_{en['counter_note']}_\n")
        L.append("The city's open-data Eco-Counter datasets hold monthly totals (2023-2025), not hourly "
                 "counts. For an hourly comparison, export hourly counts from the public Eco-Counter page "
                 "and pass `--counter-csv`.\n")
        if "counter_hourly" in en:
            L.append(f"Hourly counter join: {en['counter_hourly']['verdict']}\n")
    else:
        L.append("_Skipped (--skip-enrich)._\n")

    L.append("## 6. Recommendations: rebalancing, Notify-Me and new stations\n")
    for rec in recommendations(res, enough):
        L.append(f"- {rec}")
    L.append("")
    L.append("## Outputs\n")
    if map_ok:
        L.append("- `map.html`: stockout severity, dormant places, net flow, desire lines, unmet-demand cells")
    if charts_ok:
        L.append("- `charts.html`: hourly demand, starvation heatmap, station Pareto, idle-time survival, "
                 "trip classes, sources and sinks")
    L.append(f"- `{tables_dir.name}/`: every table above as CSV")
    L.append("- `stations.geojson`, `od_lines.geojson`: the same station rates and desire lines for QGIS / "
             "GeoPandas\n")
    path.write_text("\n".join(L), encoding="utf-8")


def save_tables(res: dict, tables_dir: Path) -> None:
    tables_dir.mkdir(parents=True, exist_ok=True)
    named = {
        "station_rates": res["sd"]["station_rates"], "hotspots": res["sd"]["hotspots"],
        "unmet_demand": res["sd"]["unmet"], "sources_sinks": res["sd"]["sources_sinks"],
        "zone_balance": res["sd"]["zone_balance"], "hourly_profile": res["sd"]["hourly"],
        "trip_classes": res["trips"]["classes"], "od_pairs": res["od"],
        "station_pareto": res["fleet"]["pareto"], "ghost_watchlist": res["fleet"]["ghost_audit"],
        "coverage_days": res["coverage"].days,
    }
    if res["fleet"]["dwell"].get("km") is not None:
        named["idle_survival"] = res["fleet"]["dwell"]["km"]
    for name, df in named.items():
        if df is not None:
            df.to_csv(tables_dir / f"{name}.csv", index=False)


def save_geo(res: dict, out: Path) -> list[str]:
    """Station points and OD lines as GeoJSON (EPSG:4326) via GeoPandas."""
    import geopandas as gpd
    from shapely.geometry import LineString

    written = []
    r = res["sd"]["station_rates"].dropna(subset=["lat", "lon"])
    g = gpd.GeoDataFrame(r, geometry=gpd.points_from_xy(r.lon, r.lat), crs="EPSG:4326")
    g.to_file(out / "stations.geojson", driver="GeoJSON")
    written.append("stations.geojson")
    od = res["od"]
    if len(od):
        lines = gpd.GeoDataFrame(
            od, geometry=[LineString([(a, b), (c, d)]) for a, b, c, d in
                          zip(od.start_lon, od.start_lat, od.end_lon, od.end_lat)], crs="EPSG:4326")
        lines.to_file(out / "od_lines.geojson", driver="GeoJSON")
        written.append("od_lines.geojson")
    return written
