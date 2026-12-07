"""Every tunable number of the pipeline, in one place, with the reason for it.

Change values here, not inside the stage modules. Times are local
(Europe/Berlin) unless a name ends in _ts (epoch seconds, UTC).
"""

from __future__ import annotations

TZ = "Europe/Berlin"

# --------------------------------------------------------------------------
# Zones (from the operator's region_id; poll_batch.py already maps them)
# 195 = mannheim, 266 = ludwigshafen, 194 = heidelberg. A Mannheim bounding
# box would swallow Ludwigshafen across the Rhine, so we never use one.
# --------------------------------------------------------------------------
HOME_ZONE = "mannheim"

# --------------------------------------------------------------------------
# Vehicle types. Copied from the live feed's vehicle_types.json on
# 2026-12-07 (nextbike_vn, GBFS 2.3). The collector stores only the id, so
# the mapping lives here. Unknown ids fall back to "standard".
# Cargo bikes have stricter return rules in Mannheim (cargo / home stations
# only), so their flows are analysed separately and never count as
# starvation evidence for normal stations.
# --------------------------------------------------------------------------
VEHICLE_TYPES = {
    # id: (name, form_factor, propulsion)
    "196": ("Classic Bike (SMARTbike 2.0)", "bicycle", "human"),
    "192": ("Classic Bike (SMARTbike 2.0, DLS)", "bicycle", "human"),
    "150": ("Classic bike", "bicycle", "human"),
    "71": ("Classic Bike", "bicycle", "human"),
    "162": ("CLASSICbike 2.0", "bicycle", "human"),
    "29": ("CARGObike", "cargo_bicycle", "human"),
    "179": ("e-CARGObike", "cargo_bicycle", "electric_assist"),
    "121": ("e-CARGObike", "cargo_bicycle", "electric_assist"),
}

# --------------------------------------------------------------------------
# Day structure
# --------------------------------------------------------------------------
# Time-of-day bands used for hotspot rankings and source/sink analysis.
# (label, first hour inclusive, last hour exclusive); night wraps midnight.
BANDS = [
    ("morning_peak", 6, 10),
    ("midday", 10, 16),
    ("evening_peak", 16, 20),
    ("night", 20, 6),
]
# "Peak hours" for the starvation rate: weekday commute windows.
PEAK_HOURS_WEEKDAY = set(range(7, 10)) | set(range(16, 19))
# Weekends have no commute peak; use the busy daytime instead.
PEAK_HOURS_WEEKEND = set(range(11, 18))

# Baden-Württemberg public holidays count as weekend days.
HOLIDAYS = {
    "2026-12-24", "2026-12-25", "2026-12-26", "2026-12-31",
    "2027-01-01", "2027-01-06", "2027-03-26", "2027-03-29", "2027-05-01",
    "2027-05-06", "2027-05-17", "2027-05-27", "2027-10-03", "2027-11-01",
    "2027-12-25", "2027-12-26",
}

# --------------------------------------------------------------------------
# Observation grid
# --------------------------------------------------------------------------
# Each poll stands for the time until the next poll, capped here. Longer gaps
# (a runner that started late, a lost Actions cache) count as unobserved
# instead of being credited to whatever value we saw last.
MAX_POLL_WEIGHT_S = 120

# --------------------------------------------------------------------------
# Stage 2: trips and rebalancing
# --------------------------------------------------------------------------
JITTER_MAX_M = 50          # dep -> arr closer than this ...
JITTER_MAX_S = 120         # ... and quicker than this = GPS jitter / cancelled rental
MAX_RIDER_SPEED_KMH = 25   # straight-line speed above this is a van, not a rider
# Van signature: many bikes vanish (or appear) close together within a few
# minutes (loading takes longer than one 60 s poll). Peak hours are treated
# more strictly because rider waves look like vans there: on Monday
# 2026-12-07 at 07:50-08:00, 8-13 bikes arrived within a minute at
# Universität Schloss / A5 / B3 (students before 08:00 lectures).
# Same at lunch and lecture changeovers (Mensa, A5, Heidelberg INF): rider
# waves arrive spread over 3-8 minutes, one or two bikes per snapshot, while
# a van unloads in ONE snapshot (2026-12-07 16:09: 14 bikes at once at
# Hauptbahnhof Mannheim). So only bikes in the same snapshot count together.
VAN_CLUSTER_RADIUS_M = 250
VAN_CLUSTER_WINDOW_S = 0     # same snapshot only (see note above)
VAN_BATCH_ANYTIME = 5        # off-peak: >= this many within window + radius = van
VAN_BATCH_OFFPEAK = 3        # night (OFFPEAK_HOURS): >= this many = van
VAN_BATCH_PEAK = 10          # peak hours: only >= this many in ONE poll at one station
OFFPEAK_HOURS = set(range(22, 24)) | set(range(0, 6))

# --------------------------------------------------------------------------
# Stage 3: supply vs demand
# --------------------------------------------------------------------------
TOP_N_HOTSPOTS = 15
# A station that is empty this share of the time AND saw no rider departure
# or arrival in the whole window is "dormant" (seasonal, closed, never
# stocked). Its emptiness says nothing about demand, so it is listed apart.
DORMANT_EMPTY_SHARE = 0.95
# Empirical-Bayes shrinkage for the departure rate when stocked: a station
# with few stocked hours borrows this many "pseudo-hours" of the zone's rate.
SHRINK_PSEUDO_HOURS = 4.0

# --------------------------------------------------------------------------
# Stage 4: fleet
# --------------------------------------------------------------------------
GHOST_MIN_PARKED_H = 48
GHOST_MIN_NEIGHBOUR_DEPARTURES = 10   # other bikes rented at that station meanwhile
WATCHLIST_MIN_PARKED_H = 12           # shown while history is too short for 48 h
# Hubs by name (Wasserturm area = Kunsthalle / Rosengarten / Friedrichsplatz).
# "Seckenheim - Wasserturm" is a different place, hence no bare "wasserturm".
HUB_NAME_REGEX = r"hauptbahnhof|hbf|marktplatz|paradeplatz|universit|schloss|kunsthalle|rosengarten|friedrichsplatz"
HUB_TOP_TURNOVER_SHARE = 0.10         # plus the busiest 10 % of stations by departures

# --------------------------------------------------------------------------
# Data sufficiency: below these the report says "not yet meaningful".
# --------------------------------------------------------------------------
MIN_DAYS_PER_DAYTYPE = 3      # distinct weekdays / weekend days per comparison
MIN_OBSERVED_HOURS = 72       # before rates are more than anecdotes
MIN_WEATHER_HOURS = 7 * 24    # and weather must actually vary
MIN_COUNTER_OVERLAP_MONTHS = 2
